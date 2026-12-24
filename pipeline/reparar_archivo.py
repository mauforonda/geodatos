#!/usr/bin/env python3

"""Job unificado de reparacion del archivo y catalogo.

Ejecuta rutinas incrementales por dataset (1 descarga, 1 subida a Archive.org, 1 commit):

- `huerfanas`: sincroniza con Archive.org carpetas en `catalog/` que no figuran como
  archivadas en `inventario.csv` (o las elimina si no existen/estan incompletas).
- `archivo`: para datasets ya archivados en `inventario.csv`, completa todo lo que les
  falte en una sola pasada: normalizacion GeoParquet 1.1, PMTiles, `datapackage.json`,
  `collection.json`, `cover.png` (compuesto desde GeoParquet) y `sample.json`.
- `geobolivia_2021`: migra capas historicas de `catalog/geobolivia_2021/catalogo.csv` al
  estandar completo (GeoParquet 1.1, PMTiles, Data Package, STAC, `cover.png`, `sample.json`),
  las incorpora a `inventario.csv` y las retira de `catalogo.csv` sin duplicarlas en la web.
"""

import argparse
import csv
import json
import shutil
import signal
import sys
import tempfile
import time
from pathlib import Path
from typing import Optional

import duckdb
import geopandas as gpd
import pandas as pd
import urllib3

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from pipeline.archivar import (  # noqa: E402
    PUBLICADOS,
    escribir_geoparquet,
    escribir_json,
    iniciar_sesion,
    intentar_pmtiles,
    muestra_no_geometrica,
    registrar_omitido,
    rutas_publicacion,
    sincronizar_item_archive_org,
    slug,
    texto_o_vacio,
    valor_json,
)
from pipeline.componer_mapa_geojson import componer_mapa_desde_archivo  # noqa: E402
from pipeline.crs import extensiones_validas_por_geoserver  # noqa: E402
from pipeline.geoparquet import bbox_lonlat_valido, esta_normalizado, inspeccionar  # noqa: E402
from pipeline.inventario import (  # noqa: E402
    FUENTES_JSON,
    INVENTARIO_CSV,
    guardar_fuentes,
    guardar_inventario,
    leer_fuentes,
    leer_inventario,
)
from pipeline.normalizar import (  # noqa: E402
    ARCHIVO as ARCHIVO_GEOPARQUET,
    DatosInconsistentesError,
    descargar_archivo,
    guardar_checkpoint,
    leer_metadata,
    normalizar_archivo,
    subir_archivos,
)
from pipeline.paquete_datos import construir_datapackage, perfilar  # noqa: E402
from pipeline.stac import (  # noqa: E402
    construir_collection,
    escribir_catalogo_fuente,
    escribir_catalogo_raiz,
    escribir_indice,
)
from pipeline.teselas import ARCHIVO as ARCHIVO_PMTILES  # noqa: E402


CATALOG_DIR = ROOT_DIR / "catalog"
GEOBOLIVIA_DIR = CATALOG_DIR / "geobolivia_2021"
GEOBOLIVIA_CSV = GEOBOLIVIA_DIR / "catalogo.csv"
GEOBOLIVIA_PUBLICADOS = GEOBOLIVIA_DIR / "publicados"
GEOBOLIVIA_GEOSERVER = "geobolivia.2021"
GEOBOLIVIA_FUENTE = "GeoBolivia (archivo 2021)"
MAX_MINUTOS_POR_DATASET = 45
DESCARGA_CHUNK = 1024 * 1024


def extraer_sample_de_geoparquet(path: Path, col_geom: str) -> dict:
    """Extrae una fila de atributos no geometricos directamente del geoparquet."""
    con = duckdb.connect()
    try:
        cols = [r[0] for r in con.execute("DESCRIBE SELECT * FROM read_parquet(?)", [str(path)]).fetchall()]
        atributos = [c for c in cols if c not in {col_geom, "bbox"}]
        if not atributos:
            return {}
        seleccion = ", ".join('"' + c.replace('"', '""') + '"' for c in atributos)
        fila = con.execute(f"SELECT {seleccion} FROM read_parquet(?) LIMIT 1", [str(path)]).fetchone()
        if not fila:
            return {}
        return {k: valor_json(v) for k, v in zip(atributos, fila, strict=True)}
    finally:
        con.close()


def descargar_url(sesion: urllib3.PoolManager, url: str, destino: Path) -> None:
    respuesta = sesion.request("GET", url, preload_content=False)
    try:
        if respuesta.status != 200:
            raise RuntimeError(f"HTTP {respuesta.status} al descargar {url}")
        with open(destino, "wb") as f:
            while chunk := respuesta.read(DESCARGA_CHUNK):
                f.write(chunk)
    finally:
        respuesta.release_conn()


def asegurar_fuente_geobolivia() -> Optional[Path]:
    fuentes = leer_fuentes(FUENTES_JSON)
    if any(f.get("nombre") == GEOBOLIVIA_GEOSERVER for f in fuentes):
        return None
    fuentes.append(
        {
            "ows": "",
            "nombre": GEOBOLIVIA_GEOSERVER,
            "descripcion": GEOBOLIVIA_FUENTE,
            "wms": False,
            "wfs": False,
            "archivar": False,
        }
    )
    guardar_fuentes(fuentes, FUENTES_JSON)
    return FUENTES_JSON


def detectar_huerfanas(inv: pd.DataFrame) -> list[tuple[Path, Optional[str], Optional[str]]]:
    """Carpetas en catalog/<fuente>/<capa> cuya fila no figura como archivado=True en inventario."""
    archivados = {
        (slug(g), slug(n))
        for g, n in zip(inv.loc[inv["archivado"], "geoserver"], inv.loc[inv["archivado"], "nombre"])
    }
    indice_inv = {(slug(g), slug(n)): (g, n) for g, n in zip(inv["geoserver"], inv["nombre"])}
    resultado = []
    for carpeta in sorted(CATALOG_DIR.glob("*/*")):
        if not carpeta.is_dir() or carpeta.parent.name == "geobolivia_2021":
            continue
        clave = (carpeta.parent.name, carpeta.name)
        if clave not in archivados:
            geo, nom = indice_inv.get(clave, (None, None))
            resultado.append((carpeta, geo, nom))
    return resultado


def reparar_huerfana(
    sesion: urllib3.PoolManager,
    carpeta: Path,
    geoserver: Optional[str],
    nombre: Optional[str],
    dry_run: bool,
) -> tuple[str, list[Path]]:
    """Intenta resincronizar una carpeta huerfana con Archive.org. Nunca borra carpetas automaticamente."""
    if not geoserver or not nombre:
        return "omitida_sin_inventario", []

    inv = leer_inventario()
    paquetes = inv[inv["archivado"]].copy()
    if dry_run:
        return "dry_run_huerfana", []

    ok, inv_act, paq_act = sincronizar_item_archive_org(sesion, inv, paquetes, geoserver, nombre)
    if ok:
        from pipeline.archivar import guardar_datasets, guardar_paquetes

        guardar_paquetes(paq_act)
        guardar_datasets(inv_act)
        return "resincronizada", [INVENTARIO_CSV, carpeta]

    return "omitida_no_completa_en_archive", []


def detectar_pendientes_archivo(inv: pd.DataFrame, items_filtro: set[str]) -> list[tuple[pd.Series, set[str]]]:
    """Devuelve lista de (fila, conjunto_tareas) para datasets archivados con reparaciones pendientes."""
    arch = inv[inv["archivado"] & inv["archive_item"].str.strip().ne("")].copy()
    if items_filtro:
        arch = arch[arch["archive_item"].isin(items_filtro)]
    arch["_bytes"] = pd.to_numeric(arch["bytes_geoparquet"], errors="coerce").astype("float64").fillna(0.0)
    arch = arch.sort_values(["_bytes", "geoserver", "nombre"], kind="mergesort")

    pendientes = []
    for _, fila in arch.iterrows():
        otipo = texto_o_vacio(fila["omitido_tipo"])
        if otipo in {"crs", "geometria"}:
            continue
        rutas = rutas_publicacion(fila["geoserver"], fila["nombre"])
        tareas: set[str] = set()
        if not bool(fila["normalizado"]):
            tareas.add("normalizar")
        tiene_pm = pd.notna(fila["bytes_pmtiles"]) and int(fila["bytes_pmtiles"]) > 0
        if not tiene_pm and otipo != "pmtiles":
            tareas.add("pmtiles")
        if not bool(fila["tiene_map_png"]):
            tareas.add("cover")
        if not bool(fila["tiene_sample_json"]) or not rutas["sample"].exists():
            tareas.add("sample")
        if not rutas["collection"].exists() or not rutas["datapackage"].exists():
            tareas.add("stac")
        if tareas:
            pendientes.append((fila, tareas))
    return pendientes


def reparar_uno_archivo(
    sesion: urllib3.PoolManager,
    fila: pd.Series,
    tareas: set[str],
    dry_run: bool,
    max_minutos: int,
) -> tuple[str, list[Path]]:
    item = texto_o_vacio(fila["archive_item"])
    geoserver = fila["geoserver"]
    nombre = fila["nombre"]
    epsg = int(fila["epsg"]) if pd.notna(fila["epsg"]) and str(fila["epsg"]).strip() != "" else None

    def timeout(signum, frame):
        raise TimeoutError(f"timeout reparando {item} despues de {max_minutos} minutos")

    previo = signal.signal(signal.SIGALRM, timeout)
    signal.alarm(max_minutos * 60)
    try:
        with tempfile.TemporaryDirectory(prefix="geodatos-reparar-") as tmpdir:
            tmp = Path(tmpdir)
            original = tmp / "original.parquet"
            salida = tmp / ARCHIVO_GEOPARQUET
            descargar_archivo(sesion, item, original)

            info_orig = inspeccionar(original)
            crs_inferido = None
            subir_parquet = False
            final = original

            if "normalizar" in tareas or not esta_normalizado(info_orig):
                if not esta_normalizado(info_orig):
                    hermanas = extensiones_validas_por_geoserver().get(geoserver)
                    crs_inferido = normalizar_archivo(original, salida, epsg, hermanas)["crs_inferido"]
                    final = salida
                    subir_parquet = True

            info_final = inspeccionar(final)
            rutas = rutas_publicacion(geoserver, nombre)
            metadata = leer_metadata(fila, rutas)

            archivos_subir: dict[str, Path] = {}
            guardados: list[Path] = [INVENTARIO_CSV]
            if subir_parquet:
                archivos_subir[ARCHIVO_GEOPARQUET] = final

            # Perfilado, Data Package, PMTiles y STAC
            necesita_perfil = bool(tareas & {"normalizar", "pmtiles", "stac"}) or subir_parquet
            perfil = None
            pmtiles = None
            omision_pmtiles = None
            datapackage = None
            coleccion = None

            if necesita_perfil:
                perfil = perfilar(final, crs_inferido)
                datapackage = construir_datapackage(metadata, perfil)
                if "pmtiles" in tareas or "stac" in tareas or subir_parquet:
                    pmtiles_path = tmp / ARCHIVO_PMTILES
                    pmtiles, omision_pmtiles = intentar_pmtiles(final, pmtiles_path)
                    if pmtiles:
                        archivos_subir[ARCHIVO_PMTILES] = pmtiles_path
                coleccion = construir_collection(metadata, perfil, pmtiles)

            # Cover PNG desde el geoparquet normalizado
            cover_path = tmp / "cover.png"
            genero_cover = False
            if "cover" in tareas and bbox_lonlat_valido(info_final["bbox_geo"] or []):
                try:
                    componer_mapa_desde_archivo(final, cover_path, source_epsg=4326)
                    if cover_path.exists():
                        archivos_subir["cover.png"] = cover_path
                        genero_cover = True
                except Exception as e:
                    print(f"{item}: aviso cover.png fallo: {e}", flush=True)

            # Sample JSON desde el geoparquet
            sample_data = None
            if "sample" in tareas:
                sample_data = extraer_sample_de_geoparquet(final, info_final["geometria"])

            if dry_run:
                return f"dry_run({','.join(sorted(tareas))})", []

            if datapackage is not None:
                dp_tmp = tmp / "datapackage.json"
                escribir_json(dp_tmp, datapackage)
                archivos_subir["datapackage.json"] = dp_tmp

            if tareas == {"cover"} and not genero_cover:
                return "sin_cambios(cover_fallo)", []

            if archivos_subir:
                subir_archivos(item, archivos_subir)

            rutas["base"].mkdir(parents=True, exist_ok=True)
            if datapackage is not None:
                escribir_json(rutas["datapackage"], datapackage)
                guardados.append(rutas["datapackage"])
            if coleccion is not None:
                escribir_json(rutas["collection"], coleccion)
                guardados.append(rutas["collection"])
            if sample_data is not None:
                escribir_json(rutas["sample"], sample_data)
                guardados.append(rutas["sample"])

            # Actualizar inventario.csv
            inv = leer_inventario()
            m = (inv["geoserver"] == geoserver) & (inv["nombre"] == nombre)
            if perfil is not None:
                inv.loc[m, "normalizado"] = True
                inv.loc[m, "bytes_geoparquet"] = final.stat().st_size
                inv.loc[m, "hash"] = perfil["hash"]
                if pmtiles:
                    inv.loc[m, "bytes_pmtiles"] = pmtiles["bytes"]
                    inv.loc[m, ["omitido_fecha", "omitido_tipo", "omitido_motivo"]] = ""
            if genero_cover:
                inv.loc[m, "tiene_map_png"] = True
            if sample_data is not None:
                inv.loc[m, "tiene_sample_json"] = bool(sample_data)
            guardar_inventario(inv)

            if omision_pmtiles:
                registrar_omitido(geoserver, nombre, "pmtiles", omision_pmtiles)

            return f"ok({','.join(sorted(tareas))})", guardados
    finally:
        signal.alarm(0)
        signal.signal(signal.SIGALRM, previo)


def leer_pendientes_geobolivia(items_filtro: set[str]) -> list[dict]:
    if not GEOBOLIVIA_CSV.exists():
        return []
    with open(GEOBOLIVIA_CSV, encoding="utf-8", newline="") as f:
        rows = list(csv.DictReader(f))
    if items_filtro:
        rows = [r for r in rows if r.get("archive_item") in items_filtro]
    rows.sort(key=lambda r: (int(r["size_bytes"]) if (r.get("size_bytes") or "").isdigit() else 10**18, r.get("nombre", "")))
    return rows


def quitar_fila_geobolivia(archive_item: str) -> None:
    if not GEOBOLIVIA_CSV.exists():
        return
    with open(GEOBOLIVIA_CSV, encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        fieldnames = reader.fieldnames or []
        restantes = [r for r in reader if r.get("archive_item") != archive_item]
    with open(GEOBOLIVIA_CSV, "w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(restantes)


def reparar_uno_geobolivia(
    sesion: urllib3.PoolManager,
    row: dict,
    dry_run: bool,
    max_minutos: int,
) -> tuple[str, list[Path]]:
    item = (row.get("archive_item") or "").strip()
    nombre = row["nombre"]
    geojson_url = (row.get("geojson_url") or "").strip()
    titulo = (row.get("titulo") or nombre).strip()
    descripcion = (row.get("descripcion") or "").strip()
    fecha_archivado = (row.get("fecha_archivado") or "2021-04-28").strip()
    tiene_cover = str(row.get("tiene_map_png", "")).strip().lower() == "true"

    def timeout(signum, frame):
        raise TimeoutError(f"timeout migrando geobolivia_2021 {item} despues de {max_minutos} minutos")

    previo = signal.signal(signal.SIGALRM, timeout)
    signal.alarm(max_minutos * 60)
    try:
        with tempfile.TemporaryDirectory(prefix="geodatos-gb2021-") as tmpdir:
            tmp = Path(tmpdir)
            geojson_path = tmp / "dataset.geojson"
            geoparquet_path = tmp / ARCHIVO_GEOPARQUET
            pmtiles_path = tmp / ARCHIVO_PMTILES
            cover_path = tmp / "cover.png"

            descargar_url(sesion, geojson_url, geojson_path)
            gdf = gpd.read_file(geojson_path)
            crs_inferido = escribir_geoparquet(gdf, geoparquet_path, GEOBOLIVIA_GEOSERVER)

            perfil = perfilar(geoparquet_path, crs_inferido)
            info_pq = inspeccionar(geoparquet_path)
            normalizado = esta_normalizado(info_pq) and bbox_lonlat_valido(info_pq["bbox_geo"] or [])

            pmtiles, omision_pmtiles = (None, None)
            if normalizado:
                pmtiles, omision_pmtiles = intentar_pmtiles(geoparquet_path, pmtiles_path)

            metadata = {
                "geoserver": GEOBOLIVIA_GEOSERVER,
                "fuente": GEOBOLIVIA_FUENTE,
                "ows": "",
                "nombre": nombre,
                "titulo": titulo,
                "descripcion": descripcion,
                "fecha_archivado": fecha_archivado,
                "archive_item": item,
            }
            datapackage = construir_datapackage(metadata, perfil)
            coleccion = construir_collection(metadata, perfil, pmtiles) if normalizado else None
            sample_data = muestra_no_geometrica(gdf)

            genero_cover = False
            if not tiene_cover and normalizado:
                try:
                    componer_mapa_desde_archivo(geoparquet_path, cover_path, source_epsg=4326)
                    genero_cover = cover_path.exists()
                except Exception as e:
                    print(f"{item}: aviso cover.png fallo: {e}", flush=True)

            if dry_run:
                return f"dry_run_gb2021(norm={normalizado},pm={bool(pmtiles)})", []

            dp_tmp = tmp / "datapackage.json"
            escribir_json(dp_tmp, datapackage)
            archivos_subir: dict[str, Path] = {
                ARCHIVO_GEOPARQUET: geoparquet_path,
                "datapackage.json": dp_tmp,
            }
            if pmtiles:
                archivos_subir[ARCHIVO_PMTILES] = pmtiles_path
            if genero_cover:
                archivos_subir["cover.png"] = cover_path
            subir_archivos(item, archivos_subir)

            rutas = rutas_publicacion(GEOBOLIVIA_GEOSERVER, nombre)
            rutas["base"].mkdir(parents=True, exist_ok=True)
            escribir_json(rutas["datapackage"], datapackage)
            if coleccion is not None:
                escribir_json(rutas["collection"], coleccion)
            escribir_json(rutas["sample"], sample_data)

            fuente_path = asegurar_fuente_geobolivia()
            bbox = perfil.get("bbox") or [None, None, None, None]
            inv = leer_inventario()
            inv = inv[~((inv["geoserver"] == GEOBOLIVIA_GEOSERVER) & (inv["nombre"] == nombre))].copy()
            nueva_fila = pd.DataFrame(
                [
                    {
                        "geoserver": GEOBOLIVIA_GEOSERVER,
                        "nombre": nombre,
                        "titulo": titulo,
                        "descripcion": descripcion,
                        "epsg": 4326 if normalizado else pd.NA,
                        "min_x": bbox[0] if len(bbox) >= 4 else pd.NA,
                        "min_y": bbox[1] if len(bbox) >= 4 else pd.NA,
                        "max_x": bbox[2] if len(bbox) >= 4 else pd.NA,
                        "max_y": bbox[3] if len(bbox) >= 4 else pd.NA,
                        "wms": False,
                        "wfs": False,
                        "wfs_activo": False,
                        "n_features": len(gdf),
                        "archivado": True,
                        "fecha_archivado": fecha_archivado,
                        "archive_item": item,
                        "bytes_geojson": geojson_path.stat().st_size,
                        "bytes_geoparquet": geoparquet_path.stat().st_size,
                        "bytes_pmtiles": pmtiles["bytes"] if pmtiles else pd.NA,
                        "hash": perfil["hash"],
                        "normalizado": normalizado,
                        "tiene_legend_png": False,
                        "tiene_map_png": tiene_cover or genero_cover,
                        "tiene_sample_json": bool(sample_data),
                    }
                ]
            )
            inv = pd.concat([inv, nueva_fila], ignore_index=True)
            guardar_inventario(inv)

            if omision_pmtiles:
                registrar_omitido(GEOBOLIVIA_GEOSERVER, nombre, "pmtiles", omision_pmtiles)

            quitar_fila_geobolivia(item)
            vieja = GEOBOLIVIA_PUBLICADOS / slug(nombre)
            vieja_existia = vieja.exists()
            if vieja_existia:
                shutil.rmtree(vieja, ignore_errors=True)

            guardados = [INVENTARIO_CSV, GEOBOLIVIA_CSV, rutas["datapackage"], rutas["sample"]]
            if coleccion is not None:
                guardados.append(rutas["collection"])
            if fuente_path:
                guardados.append(fuente_path)
            if vieja_existia:
                guardados.append(vieja)
            return f"ok_gb2021(norm={normalizado},pm={bool(pmtiles)})", guardados
    finally:
        signal.alarm(0)
        signal.signal(signal.SIGALRM, previo)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Job unificado de reparacion del catalogo.")
    parser.add_argument(
        "--rutina",
        choices=["todas", "huerfanas", "archivo", "geobolivia_2021"],
        default="todas",
    )
    parser.add_argument("--max-datasets", type=int, default=None)
    parser.add_argument("--max-minutes", type=int, default=240)
    parser.add_argument("--max-minutes-por-dataset", type=int, default=MAX_MINUTOS_POR_DATASET)
    parser.add_argument("--item", action="append", default=[], help="Limitar a estos archive_item")
    parser.add_argument("--dry-run", action="store_true", help="No sube ni modifica el repositorio")
    parser.add_argument("--commit", action="store_true", help="Commit y push por lotes")
    parser.add_argument("--commit-cada-datasets", type=int, default=10)
    parser.add_argument("--commit-cada-minutos", type=int, default=10)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    items_filtro = set(args.item)
    sesion = iniciar_sesion()
    inicio = time.monotonic()
    ultimo_commit = inicio
    reparados = fallidos = omitidos = 0
    lote_count = 0
    lote_rutas: list[Path] = []
    lote_fuentes: set[Path] = set()
    lote_etiquetas: list[str] = []

    def limite_alcanzado() -> bool:
        if args.max_datasets is not None and reparados + fallidos + omitidos >= args.max_datasets:
            return True
        if (time.monotonic() - inicio) / 60 >= args.max_minutes:
            print("Se alcanzo el limite de tiempo.", flush=True)
            return True
        return False

    def flush_checkpoint(forzar: bool = False) -> None:
        nonlocal ultimo_commit, lote_count, lote_rutas, lote_fuentes, lote_etiquetas
        if not args.commit or args.dry_run or not lote_rutas:
            return
        minutos_desde_commit = (time.monotonic() - ultimo_commit) / 60
        if not forzar and lote_count < args.commit_cada_datasets and minutos_desde_commit < args.commit_cada_minutos:
            return
        rutas_commit = list(lote_rutas)
        if lote_fuentes:
            for carpeta_fuente in sorted(lote_fuentes):
                if carpeta_fuente.exists():
                    cat = escribir_catalogo_fuente(carpeta_fuente)
                    if cat:
                        rutas_commit.append(cat)
            rutas_commit.append(escribir_catalogo_raiz())
            indice = escribir_indice()
            if indice:
                rutas_commit.append(indice)
        etiqueta = lote_etiquetas[0] if len(lote_etiquetas) == 1 else f"{len(lote_etiquetas)} datasets ({lote_etiquetas[0]}..)"
        guardar_checkpoint(f"[reparar] {etiqueta}"[:200], rutas_commit)
        ultimo_commit = time.monotonic()
        lote_count = 0
        lote_rutas = []
        lote_fuentes = set()
        lote_etiquetas = []

    inv = leer_inventario()

    try:
        # 1. Huerfanas
        if args.rutina in {"todas", "huerfanas"} and not items_filtro:
            huerfanas = detectar_huerfanas(inv)
            print(f"[huerfanas] pendientes: {len(huerfanas)}", flush=True)
            for carpeta, geo, nom in huerfanas:
                if limite_alcanzado():
                    break
                print(f"[huerfanas] {carpeta}", flush=True)
                try:
                    estado, rutas = reparar_huerfana(sesion, carpeta, geo, nom, args.dry_run)
                    print(f"  -> {estado}", flush=True)
                    if estado == "resincronizada":
                        reparados += 1
                        if not args.dry_run:
                            lote_count += 1
                            lote_rutas.extend(rutas)
                            lote_fuentes.add(carpeta.parent)
                            lote_etiquetas.append(f"huerfana {carpeta.parent.name}/{carpeta.name}")
                            flush_checkpoint()
                    else:
                        omitidos += 1
                except Exception as e:
                    fallidos += 1
                    print(f"  -> error: {e}", flush=True)

        # 2. Archivo (PMTiles, normalizacion, cover, sample, STAC)
        if args.rutina in {"todas", "archivo"} and not limite_alcanzado():
            inv = leer_inventario()
            pendientes = detectar_pendientes_archivo(inv, items_filtro)
            print(f"[archivo] pendientes: {len(pendientes)}", flush=True)
            for fila, tareas in pendientes:
                if limite_alcanzado():
                    break
                print(f"[archivo] {fila['geoserver']} / {fila['nombre']} ({','.join(sorted(tareas))})", flush=True)
                try:
                    estado, rutas = reparar_uno_archivo(
                        sesion, fila, tareas, args.dry_run, args.max_minutes_por_dataset
                    )
                    reparados += 1
                    print(f"  -> {estado}", flush=True)
                    if not args.dry_run:
                        lote_count += 1
                        lote_rutas.extend(rutas)
                        lote_fuentes.add(CATALOG_DIR / slug(fila["geoserver"]))
                        lote_etiquetas.append(f"{fila['geoserver']} {fila['nombre']}")
                        flush_checkpoint()
                except DatosInconsistentesError as e:
                    omitidos += 1
                    print(f"  -> omitido ({e.tipo}): {e}", flush=True)
                    if not args.dry_run:
                        registrar_omitido(fila["geoserver"], fila["nombre"], e.tipo, str(e))
                        lote_count += 1
                        lote_rutas.append(INVENTARIO_CSV)
                        lote_etiquetas.append(f"omitir {fila['geoserver']} {fila['nombre']}")
                        flush_checkpoint()
                except Exception as e:
                    fallidos += 1
                    print(f"  -> error: {e}", flush=True)

        # 3. GeoBolivia 2021
        if args.rutina in {"todas", "geobolivia_2021"} and not limite_alcanzado():
            pendientes_gb = leer_pendientes_geobolivia(items_filtro)
            print(f"[geobolivia_2021] pendientes: {len(pendientes_gb)}", flush=True)
            for row in pendientes_gb:
                if limite_alcanzado():
                    break
                print(f"[geobolivia_2021] {row['nombre']} ({row['archive_item']})", flush=True)
                try:
                    estado, rutas = reparar_uno_geobolivia(
                        sesion, row, args.dry_run, args.max_minutes_por_dataset
                    )
                    reparados += 1
                    print(f"  -> {estado}", flush=True)
                    if not args.dry_run:
                        lote_count += 1
                        lote_rutas.extend(rutas)
                        lote_fuentes.add(GEOBOLIVIA_DIR)
                        lote_etiquetas.append(f"geobolivia_2021 {row['nombre']}")
                        flush_checkpoint()
                except Exception as e:
                    fallidos += 1
                    print(f"  -> error: {e}", flush=True)
    finally:
        flush_checkpoint(forzar=True)

    print(f"resumen: reparados={reparados}, omitidos={omitidos}, fallidos={fallidos}", flush=True)
    if reparados == 0 and omitidos == 0 and fallidos == 0:
        return 2
    return 1 if reparados == 0 and fallidos > 0 else 0


if __name__ == "__main__":
    raise SystemExit(main())
