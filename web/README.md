# Sitio web

Sitio estático publicado en https://mauforonda.github.io/geodatos/ para buscar, previsualizar y descargar tanto las capas activas en geoservidores como las capas archivadas en Internet Archive.

## Qué construye

[construir.py](construir.py) arma el directorio `dist/` combinando los archivos de [src/](src/) con tres salidas generadas desde el catálogo:

- `dist/data/descubrir.json` ([generar_descubrir.py](generar_descubrir.py)): índice compacto de capas activas tomado de [pipeline/inventario.csv](../pipeline/inventario.csv) y [pipeline/fuentes.json](../pipeline/fuentes.json).
- `dist/data/archivar.json` ([generar_archivar.py](generar_archivar.py)): índice compacto de capas archivadas, incluidas las muestras de atributos (`sample.json`) y las capas históricas aún en [catalog/geobolivia_2021/catalogo.csv](../catalog/geobolivia_2021/catalogo.csv).
- `dist/catalog/index.parquet`: versión Parquet de [catalog/index.csv](../catalog/index.csv) para consultas remotas con DuckDB.

Las vistas previas de cada capa archivada se cargan directamente desde Internet Archive (`cover.png`), y los mapas interactivos usan un proxy en Cloudflare para leer el GeoJSON.

## Desarrollo local

```bash
python web/desarrollar.py
```

Construye el sitio y levanta un servidor local con recarga automática en `http://127.0.0.1:4173`.
