"""Estado unificado del pipeline: fuentes (`fuentes.json`) e inventario (`inventario.csv`).

Una sola fila por `(geoserver, nombre)` concentra las señales de descubrimiento,
evaluación, archivado, normalización, exclusión manual y omisiones.
"""

import json
from pathlib import Path
from typing import Dict, Optional

import pandas as pd


PIPELINE_DIR = Path(__file__).resolve().parent
ROOT_DIR = PIPELINE_DIR.parent

FUENTES_JSON = PIPELINE_DIR / "fuentes.json"
INVENTARIO_CSV = PIPELINE_DIR / "inventario.csv"

COLUMNAS_DESCUBRIR = [
    "titulo",
    "descripcion",
    "epsg",
    "min_x",
    "max_x",
    "min_y",
    "max_y",
    "wms",
    "wfs",
    "fecha_encontrado",
    "fecha_removido",
]

COLUMNAS_EVALUAR = [
    "wfs_activo",
    "fallas_wfs_90d",
    "bbox_area",
    "n_features",
    "bytes_estimados",
    "geometria_valida",
    "errores_evaluar",
    "fecha_ultima_evaluacion",
]

COLUMNAS_ARCHIVAR = [
    "archivado",
    "fecha_archivado",
    "archive_item",
    "bytes_geojson",
    "bytes_geoparquet",
    "bytes_pmtiles",
    "hash",
    "normalizado",
    "tiene_legend_png",
    "tiene_map_png",
    "tiene_sample_json",
    "errores_archivar",
    "fecha_ultimo_archivo_intento",
    "manual_fecha",
    "manual_motivo",
    "omitido_fecha",
    "omitido_tipo",
    "omitido_motivo",
]

COLUMNAS = ["geoserver", "nombre", "estado", *COLUMNAS_DESCUBRIR, *COLUMNAS_EVALUAR, *COLUMNAS_ARCHIVAR]

BOOL_COLUMNAS = [
    "wms",
    "wfs",
    "wfs_activo",
    "archivado",
    "normalizado",
    "tiene_legend_png",
    "tiene_map_png",
    "tiene_sample_json",
]

NULLABLE_BOOL_COLUMNAS = ["geometria_valida"]

INT_OBLIGATORIO_COLUMNAS = ["fallas_wfs_90d", "errores_evaluar", "errores_archivar"]

INT_OPCIONAL_COLUMNAS = [
    "epsg",
    "n_features",
    "bytes_estimados",
    "bytes_geojson",
    "bytes_geoparquet",
    "bytes_pmtiles",
]

FLOAT_COLUMNAS = ["min_x", "max_x", "min_y", "max_y", "bbox_area"]

TEXTO_COLUMNAS = [
    "geoserver",
    "nombre",
    "estado",
    "titulo",
    "descripcion",
    "fecha_encontrado",
    "fecha_removido",
    "fecha_ultima_evaluacion",
    "fecha_archivado",
    "archive_item",
    "hash",
    "fecha_ultimo_archivo_intento",
    "manual_fecha",
    "manual_motivo",
    "omitido_fecha",
    "omitido_tipo",
    "omitido_motivo",
]


def parse_bool(serie: pd.Series) -> pd.Series:
    return serie.astype(str).str.strip().eq("True")


def parse_nullable_bool(serie: pd.Series) -> pd.Series:
    return (
        serie.astype(str)
        .str.strip()
        .map({"True": True, "False": False})
        .astype("boolean")
    )


def leer_fuentes(path: Path = FUENTES_JSON) -> list[dict]:
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def guardar_fuentes(fuentes: list[dict], path: Path = FUENTES_JSON) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(fuentes, f, ensure_ascii=False, indent=2)
        f.write("\n")


def indice_fuentes(path: Path = FUENTES_JSON) -> Dict[str, dict]:
    return {entrada["nombre"]: entrada for entrada in leer_fuentes(path)}


def fuentes_excluidas(path: Path = FUENTES_JSON) -> set[str]:
    return {
        entrada["nombre"]
        for entrada in leer_fuentes(path)
        if entrada.get("archivar") is False
    }


def calcular_estado(df: pd.DataFrame) -> pd.Series:
    """Deriva el estado consolidado de cada capa a partir de sus señales."""
    archivado = parse_bool(df["archivado"]) if df["archivado"].dtype != bool else df["archivado"]
    manual = df["manual_motivo"].fillna("").astype(str).str.strip().ne("")
    wfs = parse_bool(df["wfs"]) if df["wfs"].dtype != bool else df["wfs"]
    wms = parse_bool(df["wms"]) if df["wms"].dtype != bool else df["wms"]
    removida = df["fecha_removido"].fillna("").astype(str).str.strip().ne("")
    geom = parse_nullable_bool(df["geometria_valida"]) if str(df["geometria_valida"].dtype) != "boolean" else df["geometria_valida"]
    errores_arch = pd.to_numeric(df["errores_archivar"], errors="coerce").fillna(0)

    estado = pd.Series("inactiva", index=df.index, dtype="object")
    activa = ~removida
    estado = estado.mask(activa & wms & ~wfs, "solo_wms")
    estado = estado.mask(activa & wfs & geom.isna(), "pendiente_evaluar")
    estado = estado.mask(activa & wfs & (geom.eq(False).fillna(False) | (errores_arch >= 3)), "descartada")
    estado = estado.mask(activa & wfs & geom.eq(True).fillna(False) & (errores_arch < 3), "pendiente_archivar")
    estado = estado.mask(manual, "manual")
    estado = estado.mask(archivado, "archivada")
    return estado


def asegurar_columnas(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    for col in COLUMNAS:
        if col not in df.columns:
            if col in BOOL_COLUMNAS:
                df[col] = False
            elif col in NULLABLE_BOOL_COLUMNAS:
                df[col] = pd.Series(pd.NA, index=df.index, dtype="boolean")
            elif col in INT_OBLIGATORIO_COLUMNAS:
                df[col] = 0
            elif col in INT_OPCIONAL_COLUMNAS or col in FLOAT_COLUMNAS:
                df[col] = pd.NA
            else:
                df[col] = ""
    return df


def normalizar_tipos(df: pd.DataFrame) -> pd.DataFrame:
    df = asegurar_columnas(df)
    for col in BOOL_COLUMNAS:
        if df[col].dtype != bool:
            df[col] = parse_bool(df[col])
    for col in NULLABLE_BOOL_COLUMNAS:
        if str(df[col].dtype) != "boolean":
            df[col] = parse_nullable_bool(df[col])
    for col in INT_OBLIGATORIO_COLUMNAS:
        df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0).astype(int)
    for col in INT_OPCIONAL_COLUMNAS:
        serie = (
            pd.to_numeric(df[col], errors="coerce")
            .astype("float64")
            .replace([float("inf"), float("-inf")], pd.NA)
        )
        df[col] = serie.round().astype("Int64")
    for col in FLOAT_COLUMNAS:
        df[col] = (
            pd.to_numeric(df[col], errors="coerce")
            .astype("float64")
            .replace([float("inf"), float("-inf")], pd.NA)
        )
    for col in TEXTO_COLUMNAS:
        df[col] = df[col].fillna("").astype(str)
    df["estado"] = calcular_estado(df)
    return df[COLUMNAS]


def leer_inventario(path: Path = INVENTARIO_CSV) -> pd.DataFrame:
    if not path.exists():
        return normalizar_tipos(pd.DataFrame(columns=COLUMNAS))
    df = pd.read_csv(path, keep_default_na=False, dtype=str)
    return normalizar_tipos(df)


def guardar_inventario(df: pd.DataFrame, path: Path = INVENTARIO_CSV) -> None:
    salida = normalizar_tipos(df)
    salida = salida.sort_values(["geoserver", "nombre"], kind="mergesort").reset_index(drop=True)
    path.parent.mkdir(parents=True, exist_ok=True)
    salida.to_csv(path, index=False, float_format="%.6f", date_format="%Y-%m-%d")


def ordenar_candidatos(df: pd.DataFrame) -> pd.DataFrame:
    """Ordena candidatos a archivado por prioridad (fallas WFS, descripción, tamaño estimado, área, features)."""
    if df.empty:
        return df
    base = df.copy()
    base["_tiene_desc"] = base["descripcion"].fillna("").astype(str).str.strip().ne("")
    base["_errores"] = (
        pd.to_numeric(base.get("errores_evaluar", 0), errors="coerce").fillna(0)
        + pd.to_numeric(base.get("errores_archivar", 0), errors="coerce").fillna(0)
    )
    base["_bytes"] = (
        pd.to_numeric(base.get("bytes_estimados", pd.NA), errors="coerce")
        .astype("float64")
        .fillna(float("inf"))
    )
    base["_bbox"] = (
        pd.to_numeric(base.get("bbox_area", pd.NA), errors="coerce")
        .astype("float64")
        .fillna(-1.0)
    )
    base["_nfeat"] = (
        pd.to_numeric(base.get("n_features", pd.NA), errors="coerce")
        .astype("float64")
        .fillna(-1.0)
    )
    base["_fallas"] = pd.to_numeric(base.get("fallas_wfs_90d", 0), errors="coerce").fillna(0)

    base = base.sort_values(
        by=[
            "_fallas",
            "_tiene_desc",
            "_bytes",
            "_bbox",
            "_nfeat",
            "_errores",
            "geoserver",
            "nombre",
        ],
        ascending=[False, False, True, False, False, True, True, True],
        kind="mergesort",
    )
    return base.drop(columns=["_tiene_desc", "_errores", "_bytes", "_bbox", "_nfeat", "_fallas"])
