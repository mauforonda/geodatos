# Datos geográficos de Bolivia

## Qué es

Un catálogo abierto de mapas y capas vectoriales publicadas por instituciones públicas, universidades y proyectos de investigación en Bolivia. Cada día se monitorean los geoservidores del país para registrar capas nuevas o removidas, y las capas vectoriales se archivan en Internet Archive para preservarlas aunque su servidor original deje de responder.

El catálogo reúne miles de capas sobre límites administrativos, población, infraestructura, uso de suelo, recursos hídricos, riesgos y medio ambiente en un solo índice. Permite descubrir qué datos existen, revisar sus columnas antes de descargarlos y consultar cualquier capa directamente desde DuckDB, un navegador STAC o el [visor web](https://mauforonda.github.io/geodatos/).

El repositorio guarda el catálogo y los metadatos de cada capa. Los archivos de datos y teselas de mapa viven en Internet Archive.

## Cómo usarlo

### Estructura

```text
catalog/
├── catalog.json                  catálogo raíz para navegadores STAC
├── index.csv                     índice tabular de todas las capas archivadas
└── <fuente>/
    ├── catalog.json              catálogo de esa fuente
    └── <capa>/
        ├── collection.json       metadatos espaciales, columnas y enlaces de descarga
        ├── datapackage.json      esquema detallado: tipos, rangos, categorías y ejemplos
        └── sample.json           una fila de atributos de ejemplo
pipeline/                         scripts, fuentes e inventario vivo (ver pipeline/README.md)
web/                              sitio web estático publicado en GitHub Pages (ver web/README.md)
tests/                            pruebas automáticas
```

El índice tabular también se publica en formato Parquet en `https://mauforonda.github.io/geodatos/catalog/index.parquet`, para consultarlo por internet sin clonar el repositorio.

### Buscar capas

La forma más rápida de explorar el catálogo es consultar [catalog/index.csv](catalog/index.csv) con DuckDB. Por ejemplo, para buscar capas sobre municipios:

```sql
SELECT fuente, titulo, n_features, geoparquet_url, pmtiles_url
FROM read_csv('catalog/index.csv')
WHERE titulo ILIKE '%municipio%'
ORDER BY n_features DESC
LIMIT 20;
```

Antes de descargar una capa grande, revisa su `datapackage.json` o `collection.json` dentro de `catalog/<fuente>/<capa>/`. Ahí están las columnas, los tipos de datos, los rangos numéricos y las categorías de texto sin necesidad de bajar el archivo completo.

### Leer una capa directamente

Cada capa archivada está en Internet Archive en formato GeoParquet, con coordenadas en longitud y latitud y una columna `bbox` que permite leer solo el área que te interesa sin descargar todo el archivo. Por ejemplo, para consultar entidades dentro de una zona de La Paz:

```sql
INSTALL spatial; LOAD spatial;

SELECT *
FROM read_parquet('https://archive.org/download/<archive_item>/dataset.geoparquet')
WHERE bbox.xmin <= -68.0 AND bbox.xmax >= -68.3
  AND bbox.ymin <= -16.4 AND bbox.ymax >= -16.6;
```

También puedes abrir [catalog/catalog.json](catalog/catalog.json) con cualquier navegador compatible con STAC, o explorar y descargar capas desde la [página web](https://mauforonda.github.io/geodatos/).

### Preguntas comunes

**¿Dónde veo si una capa está duplicada en varias fuentes?** Usa la columna `hash` en [catalog/index.csv](catalog/index.csv). Dos filas con el mismo `hash` tienen exactamente el mismo esquema y los mismos registros, aunque provengan de servidores distintos o tengan nombres diferentes.

**¿Por qué una capa aparece en el archivo pero ya no existe en su servidor?** El archivo es histórico: cuando una institución retira una capa o su servidor cae, la copia preservada permanece en [catalog/](catalog/) y en Internet Archive.

**¿Dónde veo las capas que aún no fueron archivadas (incluidas las que solo tienen imagen WMS)?** En [pipeline/inventario.csv](pipeline/inventario.csv), filtrando por la columna `estado` (`solo_wms`, `pendiente_evaluar`, `pendiente_archivar` o `manual`).

## Límites y cuidados

- **Fidelidad a las fuentes.** Cada capa conserva los nombres de columnas, valores y geometrías originales tal como los publica su institución, sin armonizar esquemas ni reparar geometrías.
- **Solo capas vectoriales.** No se archivan capas raster (imágenes satelitales o mapas solo en imagen), únicamente puntos, líneas y polígonos.
- **Sin fechas de vigencia ni licencias estandarizadas.** Los servidores de origen casi nunca las informan.
- **Coordenadas declaradas mal en origen.** Algunos geoservidores publican coordenadas en metros pero declaran longitud y latitud. Durante el archivado se intenta inferir el sistema correcto dentro de Bolivia; un grupo pequeño donde esto no se puede determinar con certeza queda marcado como `normalizado = False` y no aparece en el árbol STAC.
- **Capas sin teselas de mapa.** La mayoría de las capas archivadas tiene teselas vectoriales (`pmtiles_url`) para visualización rápida, pero las capas sin geometrías o demasiado grandes no las incluyen.
- **Capas históricas en migración.** Un conjunto recuperado de un archivo anterior de GeoBolivia se está integrando gradualmente al mismo formato del catálogo; las capas pendientes siguen en [catalog/geobolivia_2021/catalogo.csv](catalog/geobolivia_2021/catalogo.csv).

## Cómo se produce y actualiza

El proceso automático que monitorea los geoservidores, evalúa candidatos, archiva capas y mantiene el catálogo está documentado en [pipeline/README.md](pipeline/README.md). El sitio web está documentado en [web/README.md](web/README.md).
