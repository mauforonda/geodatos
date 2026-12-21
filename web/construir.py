#!/usr/bin/env python3

import shutil
from pathlib import Path

import duckdb

from generar_archivar import main as generar_archivar_main
from generar_descubrir import main as generar_descubrir_main


BASE_DIR = Path(__file__).resolve().parent
ROOT_DIR = BASE_DIR.parent
SRC_DIR = BASE_DIR / "src"
DIST_DIR = BASE_DIR / "dist"
FAVICON_SRC = SRC_DIR / "favicon.png"
INDEX_CSV = ROOT_DIR / "catalog" / "index.csv"


def copiar_fuentes() -> None:
    if DIST_DIR.exists():
        shutil.rmtree(DIST_DIR)
    shutil.copytree(SRC_DIR, DIST_DIR)

    if FAVICON_SRC.exists():
        shutil.copy2(FAVICON_SRC, DIST_DIR / "favicon.png")


def generar_indice_parquet() -> None:
    if not INDEX_CSV.exists():
        return
    destino = DIST_DIR / "catalog" / "index.parquet"
    destino.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    try:
        con.execute(
            f"COPY (SELECT * FROM read_csv_auto('{INDEX_CSV.as_posix()}')) "
            f"TO '{destino.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)"
        )
    finally:
        con.close()


def main() -> int:
    copiar_fuentes()
    generar_descubrir_main()
    generar_archivar_main()
    generar_indice_parquet()
    print(f"web: build listo en {DIST_DIR}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
