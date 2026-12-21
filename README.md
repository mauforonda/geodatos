# Datos geográficos de Bolivia

Catálogo abierto de capas vectoriales de geoservidores de Bolivia, archivadas en Internet Archive como **GeoParquet 1.1** y **PMTiles**, y documentadas con **STAC 1.1.0** y **Data Package v2**.

- Sitio web: https://mauforonda.github.io/geodatos/
- Catálogo STAC raíz: [`catalog/catalog.json`](catalog/catalog.json)
- Índice tabular (CSV en git / DuckDB): [`catalog/index.csv`](catalog/index.csv) (también publicado en Parquet en `https://mauforonda.github.io/geodatos/catalog/index.parquet`)
- Cómo se descubren, evalúan, archivan y reparan los datos: [`pipeline/README.md`](pipeline/README.md)

## Estructura del repositorio

```text
catalog/          # El catálogo público (árbol STAC + Data Package + index.csv)
├── catalog.json  # Catálogo STAC raíz
├── index.csv     # Índice plano de todas las capas archivadas (amigable con git y DuckDB)
└── <fuente>/
    ├── catalog.json
    └── <capa>/
        ├── collection.json   # STAC 1.1.0 (extensión, columnas, GeoParquet, PMTiles)
        ├── datapackage.json  # Data Package v2 (esquema, restricciones, categorías)
        └── sample.json       # Muestra de atributos (usada por la web actual)

pipeline/         # Infraestructura de descubrimiento, evaluación, archivado y reparación (ver pipeline/README.md)
├── fuentes.json      # Directorio de geoservidores (con "archivar": false para excluidos)
├── inventario.csv    # Estado único de todas las capas (descubiertas → evaluadas → archivadas)
├── descubrir.py      # Monitoreo de servicios WMS/WFS
├── evaluar.py        # Estimación de tamaño y validación de geometrías
├── archivar.py       # Descarga WFS, empaquetado GeoParquet/PMTiles y subida a Archive.org
├── normalizar.py     # Normalización retroactiva de GeoParquet y generación de PMTiles
├── stac.py           # Reconstrucción de catalog.json y catalog/index.csv
└── logs/             # Logs de disponibilidad y corridas

web/              # Sitio estático publicado en GitHub Pages
tests/            # Pruebas unitarias
```

## Cómo explorar el catálogo

### Con DuckDB (recomendado para búsqueda y análisis)

```sql
-- Buscar capas archivadas por tema o fuente
SELECT fuente, titulo, n_features, geoparquet_url, pmtiles_url
FROM 'catalog/index.csv'
WHERE titulo ILIKE '%municipio%'
ORDER BY n_features DESC
LIMIT 20;

-- Consultar directamente un GeoParquet archivado por extensión espacial
INSTALL spatial; LOAD spatial;
SELECT *
FROM read_parquet('https://archive.org/download/<archive_item>/dataset.geoparquet')
WHERE bbox.xmin <= -68.0 AND bbox.xmax >= -68.3
  AND bbox.ymin <= -16.4 AND bbox.ymax >= -16.6;
```

### Como catálogo STAC

El punto de entrada es `catalog/catalog.json`. Cada fuente es un subcatálogo (`catalog/<fuente>/catalog.json`) y cada capa es una colección (`catalog/<fuente>/<capa>/collection.json`) con enlaces relativos y assets directos a GeoParquet (`data`), Data Package (`datapackage`) y teselas vectoriales (`pmtiles`).

## Desarrollo local

```bash
# Reconstruir catálogos STAC e index.csv
python -m pipeline.stac

# Construir y servir la web en http://127.0.0.1:4173
python web/desarrollar.py
```
