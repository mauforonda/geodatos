"""Catalogo STAC estatico de los datasets archivados e indice tabular (`index.csv`).

Sigue la estructura de https://github.com/cholmes/portolan-nl-catalog: un catalogo raiz, un catalogo por
fuente y una coleccion por dataset, todos con enlaces relativos entre si y sin items:

    catalog/catalog.json
    catalog/index.csv
    catalog/<geoserver>/catalog.json
    catalog/<geoserver>/<dataset>/collection.json

Cada corrida que perfila un dataset escribe su coleccion (`construir_collection`). Los catalogos y el
indice tabular se reconstruyen a partir de las colecciones e inventario existentes (`escribir_catalogos`).
"""

import json
import re
from pathlib import Path
from typing import Optional
from urllib.parse import quote

import duckdb

from pipeline.inventario import INVENTARIO_CSV, indice_fuentes

PIPELINE_DIR = Path(__file__).resolve().parent
ROOT_DIR = PIPELINE_DIR.parent
CATALOGO_DIR = ROOT_DIR / "catalog"
CATALOGO_RAIZ = CATALOGO_DIR / "catalog.json"
INDICE_CSV = CATALOGO_DIR / "index.csv"

STAC_VERSION = "1.1.0"
ID_RAIZ = "geodatos-bolivia"
TITULO_RAIZ = "Datos geográficos de Bolivia"
DESCRIPCION_RAIZ = (
    "Capas vectoriales de geoservidores de Bolivia, archivadas en Archive.org como GeoParquet y PMTiles. "
    "Cada fuente es un catálogo y cada capa una colección."
)
EXTENSIONES = {
    "tabla": "https://stac-extensions.github.io/table/v1.2.0/schema.json",
    "vector": "https://stac-extensions.github.io/vector/v0.1.0/schema.json",
    "proyeccion": "https://stac-extensions.github.io/projection/v2.0.0/schema.json",
    "archivo": "https://stac-extensions.github.io/file/v2.1.0/schema.json",
    "mapas_web": "https://stac-extensions.github.io/web-map-links/v1.3.0/schema.json",
}
TIPO_JSON = "application/json"
PREFIJO_MULTIHASH_SHA256 = "1220"


def escribir(path: Path, datos: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(datos, f, ensure_ascii=False, indent=2)
        f.write("\n")


def url_archive(item: str, archivo: str) -> str:
    return f"https://archive.org/download/{quote(item)}/{quote(archivo)}"


def enlaces_base(raiz: str, padre: Optional[str], titulo_padre: Optional[str]) -> list[dict]:
    enlaces = [{"rel": "root", "href": raiz, "type": TIPO_JSON, "title": TITULO_RAIZ}]
    if padre is not None:
        enlaces.append({"rel": "parent", "href": padre, "type": TIPO_JSON, "title": titulo_padre})
    return enlaces


def columnas_tabla(perfil: dict) -> list[dict]:
    descripciones = {c["name"]: c.get("description") for c in perfil["campos"]}
    columnas = []
    for nombre, tipo in perfil["tipos"].items():
        columna = {"name": nombre, "type": tipo}
        if descripciones.get(nombre):
            columna["description"] = descripciones[nombre]
        columnas.append(columna)
    return columnas


def construir_collection(metadata: dict, perfil: dict, pmtiles: Optional[dict] = None) -> dict:
    """Coleccion de un dataset archivado con geoparquet normalizado y, si existe, sus teselas."""
    item = metadata["archive_item"]
    titulo = (metadata.get("titulo") or metadata["nombre"]).strip()
    descripcion = (metadata.get("descripcion") or "").strip() or titulo
    ows = (metadata.get("ows") or "").strip()
    fuente = (metadata.get("fuente") or metadata.get("geoserver") or "").strip()
    titulo_fuente = fuente or metadata["geoserver"]

    extensiones = [EXTENSIONES[k] for k in ("tabla", "vector", "proyeccion", "archivo")]
    activos = {
        "data": {
            "href": url_archive(item, "dataset.geoparquet"),
            "type": "application/vnd.apache.parquet",
            "title": "GeoParquet",
            "roles": ["data"],
            "proj:code": "EPSG:4326",
            "file:size": perfil["bytes"],
            "file:checksum": PREFIJO_MULTIHASH_SHA256 + perfil["sha256"],
        },
    }
    enlaces = enlaces_base("../../catalog.json", "../catalog.json", titulo_fuente)
    if ows:
        enlaces.append({"rel": "via", "href": ows, "type": "text/html", "title": "Servicio de origen"})
    coleccion = {
        "type": "Collection",
        "id": item,
        "stac_version": STAC_VERSION,
        "stac_extensions": extensiones,
        "title": titulo,
        "description": descripcion,
        "license": "other",
        "extent": {
            "spatial": {"bbox": [perfil["bbox"]]},
            "temporal": {"interval": [[None, None]]},
        },
        "providers": [
            {"name": titulo_fuente, "roles": ["producer"], **({"url": ows} if ows else {})},
            {"name": "Internet Archive", "roles": ["host"], "url": f"https://archive.org/details/{quote(item)}"},
        ],
        "table:primary_geometry": perfil["geometria"],
        "table:row_count": perfil["filas"],
        "table:columns": columnas_tabla(perfil),
        "summaries": {"vector:geometry_types": perfil["tipos_geometria"]},
        "assets": activos,
    }
    activos["datapackage"] = {
        "href": "./datapackage.json",
        "type": TIPO_JSON,
        "title": "Data Package: columnas, tipos y categorías",
        "roles": ["metadata"],
    }
    if pmtiles:
        coleccion["stac_extensions"].append(EXTENSIONES["mapas_web"])
        href = url_archive(item, "dataset.pmtiles")
        activos["pmtiles"] = {
            "href": href,
            "type": "application/vnd.pmtiles",
            "title": "Teselas vectoriales (PMTiles)",
            "roles": ["visual"],
            "file:size": pmtiles["bytes"],
            "file:checksum": PREFIJO_MULTIHASH_SHA256 + pmtiles["sha256"],
        }
        enlaces.append(
            {
                "rel": "pmtiles",
                "href": href,
                "type": "application/vnd.pmtiles",
                "pmtiles:layers": [pmtiles["capa"]],
            }
        )
        coleccion["pmtiles:min_zoom"] = pmtiles["min_zoom"]
        coleccion["pmtiles:max_zoom"] = pmtiles["max_zoom"]
        coleccion["pmtiles:tile_type"] = "mvt"
        coleccion["pmtiles:center"] = pmtiles["centro"]
        coleccion["pmtiles:properties"] = pmtiles["propiedades"]
    coleccion["links"] = enlaces
    return coleccion


def leer_json(path: Path) -> dict:
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def hijos(carpeta: Path, nombre_archivo: str) -> list[dict]:
    """Enlaces `child` a los `nombre_archivo` de las subcarpetas, con el titulo de cada uno."""
    enlaces = []
    for path in sorted(carpeta.glob(f"*/{nombre_archivo}")):
        enlaces.append(
            {
                "rel": "child",
                "href": f"./{path.parent.name}/{nombre_archivo}",
                "type": TIPO_JSON,
                "title": leer_json(path).get("title", path.parent.name),
            }
        )
    return enlaces


def catalogo_fuente(
    raiz: str, id_: str, titulo: str, descripcion: str, hijos_: list[dict], via: Optional[str]
) -> dict:
    enlaces = enlaces_base(raiz, raiz, TITULO_RAIZ)
    if via:
        enlaces.append({"rel": "via", "href": via, "type": "text/html", "title": "Servicio de origen"})
    return {
        "type": "Catalog",
        "id": id_,
        "stac_version": STAC_VERSION,
        "title": titulo,
        "description": descripcion,
        "links": enlaces + hijos_,
    }


def _slug(texto: str) -> str:
    return re.sub(r"_+", "_", re.sub(r"[^0-9A-Za-z]+", "_", texto.strip())).strip("_").lower()


def _fuentes_por_slug() -> dict[str, dict]:
    try:
        return {_slug(nombre): datos for nombre, datos in indice_fuentes().items()}
    except FileNotFoundError:
        return {}


def escribir_catalogo_fuente(carpeta: Path) -> Optional[Path]:
    """Catalogo de `catalog/<fuente>/` con todas sus colecciones. None si no tiene."""
    colecciones = hijos(carpeta, "collection.json")
    if not colecciones:
        return None
    fuente_cfg = _fuentes_por_slug().get(carpeta.name, {})
    titulo = (fuente_cfg.get("descripcion") or fuente_cfg.get("nombre") or "").strip()
    ows = fuente_cfg.get("ows")
    if not titulo:
        primera = next((leer_json(c) for c in sorted(carpeta.glob("*/collection.json"))), {})
        productor = next(
            (p for p in primera.get("providers", []) if "producer" in (p.get("roles") or [])),
            {},
        )
        titulo = (productor.get("name") or carpeta.name).strip()
        ows = ows or productor.get("url")
    descripcion = f"Capas archivadas del servicio {ows}." if ows else f"Capas archivadas de {titulo}."
    destino = carpeta / "catalog.json"
    escribir(destino, catalogo_fuente("../catalog.json", carpeta.name, titulo, descripcion, colecciones, ows))
    return destino


def escribir_catalogo_raiz() -> Path:
    """Catalogo raiz con un hijo por cada catalogo de fuente existente."""
    raiz = CATALOGO_RAIZ
    catalogos = sorted(CATALOGO_DIR.glob("*/catalog.json"))
    hijos_raiz = [
        {
            "rel": "child",
            "href": f"./{path.parent.relative_to(raiz.parent).as_posix()}/catalog.json",
            "type": TIPO_JSON,
            "title": leer_json(path)["title"],
        }
        for path in catalogos
    ]
    escribir(
        raiz,
        {
            "type": "Catalog",
            "id": ID_RAIZ,
            "stac_version": STAC_VERSION,
            "title": TITULO_RAIZ,
            "description": DESCRIPCION_RAIZ,
            "links": [{"rel": "root", "href": "./catalog.json", "type": TIPO_JSON, "title": TITULO_RAIZ}, *hijos_raiz],
        },
    )
    return raiz


def _construir_tabla_indice(con: duckdb.DuckDBPyConnection) -> bool:
    if not INVENTARIO_CSV.exists():
        return False
    fuentes = indice_fuentes()
    filas = con.execute(
        """
        SELECT
            geoserver,
            nombre,
            titulo,
            descripcion,
            fecha_archivado,
            archive_item,
            TRY_CAST(epsg AS INTEGER) AS epsg,
            TRY_CAST(min_x AS DOUBLE) AS min_x,
            TRY_CAST(min_y AS DOUBLE) AS min_y,
            TRY_CAST(max_x AS DOUBLE) AS max_x,
            TRY_CAST(max_y AS DOUBLE) AS max_y,
            TRY_CAST(n_features AS BIGINT) AS n_features,
            TRY_CAST(bytes_geojson AS BIGINT) AS bytes_geojson,
            TRY_CAST(bytes_geoparquet AS BIGINT) AS bytes_geoparquet,
            TRY_CAST(bytes_pmtiles AS BIGINT) AS bytes_pmtiles,
            CAST(normalizado AS BOOLEAN) AS normalizado,
            hash
        FROM read_csv_auto(?, all_varchar=true)
        WHERE archivado = 'True' AND archive_item IS NOT NULL AND archive_item != ''
        ORDER BY geoserver, nombre
        """,
        [str(INVENTARIO_CSV)],
    ).fetchall()

    registros = []
    for row in filas:
        geoserver, nombre, titulo, descripcion, fecha, item = row[:6]
        slug_geo, slug_nom = _slug(geoserver), _slug(nombre)
        fuente = (fuentes.get(geoserver, {}).get("descripcion") or geoserver).strip()
        col_rel = f"{slug_geo}/{slug_nom}/collection.json"
        dp_rel = f"{slug_geo}/{slug_nom}/datapackage.json"
        tiene_col = (CATALOGO_DIR / col_rel).exists()
        tiene_dp = (CATALOGO_DIR / dp_rel).exists()
        tiene_pm = row[14] is not None and row[14] > 0
        registros.append(
            (
                geoserver,
                fuente,
                nombre,
                titulo or nombre,
                descripcion or "",
                fecha or "",
                item,
                row[6],
                row[7],
                row[8],
                row[9],
                row[10],
                row[11],
                row[12],
                row[13],
                row[14],
                bool(row[15]),
                row[16] or "",
                url_archive(item, "dataset.geoparquet"),
                url_archive(item, "dataset.pmtiles") if tiene_pm else None,
                col_rel if tiene_col else None,
                dp_rel if tiene_dp else None,
            )
        )

    con.execute(
        """
        CREATE TABLE indice (
            geoserver VARCHAR,
            fuente VARCHAR,
            nombre VARCHAR,
            titulo VARCHAR,
            descripcion VARCHAR,
            fecha_archivado VARCHAR,
            archive_item VARCHAR,
            epsg INTEGER,
            min_x DOUBLE,
            min_y DOUBLE,
            max_x DOUBLE,
            max_y DOUBLE,
            n_features BIGINT,
            bytes_geojson BIGINT,
            bytes_geoparquet BIGINT,
            bytes_pmtiles BIGINT,
            normalizado BOOLEAN,
            hash VARCHAR,
            geoparquet_url VARCHAR,
            pmtiles_url VARCHAR,
            collection_path VARCHAR,
            datapackage_path VARCHAR
        )
        """
    )
    con.executemany(
        "INSERT INTO indice VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        registros,
    )
    return True


def escribir_indice(destino: Path = INDICE_CSV) -> Optional[Path]:
    """Genera `catalog/index.csv` (texto plano, amigable con git y DuckDB) con las capas archivadas."""
    con = duckdb.connect()
    try:
        if not _construir_tabla_indice(con):
            return None
        destino.parent.mkdir(parents=True, exist_ok=True)
        con.execute(f"COPY indice TO '{destino.as_posix()}' (HEADER, DELIMITER ',')")
        return destino
    finally:
        con.close()


def escribir_indice_parquet(destino: Path) -> Optional[Path]:
    """Genera un Parquet ZSTD derivado del indice (para publicacion estatica en GitHub Pages)."""
    con = duckdb.connect()
    try:
        if not _construir_tabla_indice(con):
            return None
        destino.parent.mkdir(parents=True, exist_ok=True)
        con.execute(f"COPY indice TO '{destino.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)")
        return destino
    finally:
        con.close()


def actualizar_catalogos(carpeta_fuente: Path, incluir_indice: bool = True) -> list[Path]:
    """Catalogo de una fuente, raiz e indice tabular, tras escribir una coleccion nueva."""
    fuente = escribir_catalogo_fuente(carpeta_fuente)
    rutas = [*([fuente] if fuente else []), escribir_catalogo_raiz()]
    if incluir_indice:
        indice = escribir_indice()
        if indice:
            rutas.append(indice)
    return rutas


def escribir_catalogos() -> list[Path]:
    """Reconstruye todos los catalogos e indice con las colecciones existentes."""
    fuentes = [
        escribir_catalogo_fuente(c)
        for c in sorted(p for p in CATALOGO_DIR.iterdir() if p.is_dir())
    ]
    rutas = [*[f for f in fuentes if f], escribir_catalogo_raiz()]
    indice = escribir_indice()
    if indice:
        rutas.append(indice)
    return rutas


def main() -> int:
    catalogos = escribir_catalogos()
    print(f"catalogos e indice escritos: {len(catalogos)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
