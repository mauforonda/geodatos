# Pipeline de procesamiento

Esta carpeta contiene la infraestructura que descubre capas en geoservidores de Bolivia, evalúa cuáles conviene preservar, las archiva en Internet Archive y actualiza el catálogo público en [`catalog/`](../catalog/).

El estado completo del proceso vive en dos archivos:

- [fuentes.json](fuentes.json): directorio de geoservidores y servicios activos (WMS y WFS).
- [inventario.csv](inventario.csv): tabla única con una fila por capa `(geoserver, nombre)` que registra su paso por cada etapa y su `estado` actual.

## Ciclo de vida de una colección

Una colección de capas pasa por cinco etapas desde que su geoservidor entra en [fuentes.json](fuentes.json) hasta que aparece en la página pública.

### 1. Alta y mantenimiento de la fuente

Un geoservidor se agrega a [fuentes.json](fuentes.json) de forma manual o con [probar_candidato.py](probar_candidato.py). El script deriva el endpoint `/ows`, consulta `GetCapabilities` de WMS y WFS y guarda la entrada si algún servicio responde con capas. Para monitorear una fuente sin archivar sus capas automáticamente, se agrega `"archivar": false` en su entrada.

Cada sábado a las 04:00 UTC, [reparar.py](reparar.py) ([workflow](../.github/workflows/reparar_directorio.yml)) comprueba qué servicios WMS y WFS responden en cada servidor y actualiza [fuentes.json](fuentes.json).

### 2. Descubrimiento diario

Todos los días a las 04:00 UTC, [descubrir.py](descubrir.py) ([workflow](../.github/workflows/actualizar.yml)) consulta `GetCapabilities` (WMS 1.3.0 y WFS 1.0.0) en cada fuente activa, descarta capas de ejemplo de GeoServer (`topp:`, `sf:`, `tiger:`, etc.) y enriquece títulos y descripciones con [metadatos.py](metadatos.py).

Cada corrida registra tiempos y errores en [logs/descubrir.csv](logs/descubrir.csv) y actualiza [inventario.csv](inventario.csv):

- Las capas de un servidor consultado por primera vez entran sin `fecha_encontrado`. Las capas nuevas en un servidor ya conocido reciben la fecha del día.
- Si una capa solo expone WMS, queda en estado `solo_wms`. Si expone WFS, queda en `pendiente_evaluar`.
- Si una capa desaparece de un servidor accesible que sigue en [fuentes.json](fuentes.json), se registra `fecha_removido` y pasa a estado `inactiva`.

### 3. Evaluación y priorización

A continuación de `descubrir.py`, en el mismo workflow, [evaluar.py](evaluar.py) actualiza para todas las filas las señales locales (`wfs_activo`, `bbox_area` y `fallas_wfs_90d` calculadas sobre [logs/descubrir.csv](logs/descubrir.csv)).

Solo para las capas WFS activas, no archivadas y con `geometria_valida` pendiente, `evaluar.py` consulta el servidor: pide el conteo de entidades (`GetFeature` con `resultType=hits`) y una muestra GeoJSON en EPSG:4326. Con esa muestra estima el tamaño total (`bytes_estimados`) y verifica que las coordenadas estén dentro de un rango mundial válido.

- Si la geometría es válida, la capa pasa a `pendiente_archivar`.
- Si no es válida, pasa a `descartada`.

### 4. Archivado y catalogación

Cada seis horas (01:00, 07:00, 13:00 y 19:00 UTC), [archivar.py](archivar.py) ([workflow](../.github/workflows/archivar.yml)) archiva capas una por una durante una ventana máxima de cinco horas, haciendo commit tras cada dataset.

El script selecciona las capas en estado `pendiente_archivar` cuya fuente no esté excluida y que tengan menos de tres errores de archivado. Las ordena priorizando servidores con más fallas recientes (`fallas_wfs_90d`), capas con descripción, menor tamaño estimado, mayor extensión espacial, mayor número de entidades y menos errores previos. Si una capa supera 1 GB en la estimación o en la descarga real, queda marcada como `manual` y se omite en corridas automáticas.

Para cada capa seleccionada, `archivar.py` ejecuta estos pasos:

1. **Descarga WFS**: baja todas las entidades de forma paginada a `dataset.geojson`.
2. **GeoParquet 1.1**: convierte los datos a `dataset.geoparquet` en EPSG:4326, con columna `bbox`, orden Hilbert, hasta 49.152 filas por grupo y compresión ZSTD ([geoparquet.py](geoparquet.py)). Si las coordenadas no corresponden al sistema declarado, [crs.py](crs.py) intenta inferir el CRS entre UTM 19S, 20S, 21S y Web Mercator.
3. **Data Package v2**: [paquete_datos.py](paquete_datos.py) perfila el GeoParquet y genera `datapackage.json` con tipos de columna, restricciones, ejemplos, categorías y un hash de contenido (`hash`).
4. **PMTiles**: [teselas.py](teselas.py) genera `dataset.pmtiles` desde el GeoParquet. Si la capa no tiene geometrías, supera 150 MB o falla el teselado, registra `omitido_tipo = pmtiles` en [inventario.csv](inventario.csv) y continúa sin bloquear el archivado.
5. **Vistas auxiliares y STAC**: genera `cover.png` ([componer_mapa.py](componer_mapa.py), con respaldo desde el GeoParquet en [componer_mapa_geojson.py](componer_mapa_geojson.py) si WMS falla), descarga `legend.png` desde WMS si está disponible, guarda una fila de atributos en `sample.json` y construye `collection.json` (STAC 1.1.0) con [stac.py](stac.py).
6. **Subida a Internet Archive**: publica el paquete completo en el item `geodatosbolivia_<slug_fuente>_<slug_capa>` (`dataset.geojson`, `dataset.geoparquet`, `dataset.pmtiles`, `datapackage.json`, `metadata.json`, `cover.png` y `legend.png`).
7. **Actualización del catálogo local**: guarda solo `collection.json`, `datapackage.json` y `sample.json` en `catalog/<slug_fuente>/<slug_capa>/`. Las imágenes (`cover.png` y `legend.png`) quedan solo en Internet Archive.
8. **Índices y estado**: [stac.py](stac.py) reconstruye el `catalog.json` de la fuente, el catálogo raíz [catalog/catalog.json](../catalog/catalog.json) y el índice tabular [catalog/index.csv](../catalog/index.csv). Por último, `archivar.py` marca la capa como `archivada` en [inventario.csv](inventario.csv) y anota la corrida en [logs/archivar.csv](logs/archivar.csv).

#### Reparación y normalización retroactiva

[reparar_archivo.py](reparar_archivo.py) ([workflow](../.github/workflows/reparar_archivo.yml)) corre cada seis horas (hasta 4 horas por corrida) y guarda checkpoints por lote (cada 10 datasets o 10 minutos, además de un checkpoint final) con tres rutinas incrementales:

- `huerfanas`: sincroniza con Internet Archive carpetas en `catalog/` que no figuran como archivadas en [inventario.csv](inventario.csv) (sin borrar carpetas automáticamente si están incompletas).
- `archivo`: descarga una sola vez `dataset.geoparquet` para cada dataset archivado al que le falte normalización, PMTiles, `cover.png`, `sample.json` o descriptores STAC/Data Package, genera todo lo faltante y sube una sola vez a Internet Archive.
- `geobolivia_2021`: migra las capas históricas de [`catalog/geobolivia_2021/catalogo.csv`](../catalog/geobolivia_2021/catalogo.csv) al mismo estándar (GeoParquet 1.1, PMTiles, Data Package, STAC, `cover.png` y `sample.json`) y las integra en [inventario.csv](inventario.csv).

### 5. Publicación en la página

Cada push a `master` que modifica `catalog/`, [inventario.csv](inventario.csv), [fuentes.json](fuentes.json) o `web/` (y una corrida diaria a las 00:35 UTC) dispara [publicar.yml](../.github/workflows/publicar.yml), que ejecuta [web/construir.py](../web/construir.py):

- [web/generar_descubrir.py](../web/generar_descubrir.py) toma las capas activas de [inventario.csv](inventario.csv) y [fuentes.json](fuentes.json) y genera `web/dist/data/descubrir.json`.
- [web/generar_archivar.py](../web/generar_archivar.py) toma las capas archivadas de [inventario.csv](inventario.csv), las colecciones históricas (`catalog/*/catalogo.csv`), [fuentes.json](fuentes.json) y cada `sample.json` en `catalog/` y genera `web/dist/data/archivar.json`.

GitHub Actions publica `web/dist/` en GitHub Pages. La página carga `descubrir.json` y `archivar.json`, muestra las miniaturas directamente desde `archive.org/download/<item>/cover.png`, enlaza las descargas de GeoParquet y GeoJSON en Internet Archive y carga mapas interactivos mediante un proxy en Cloudflare.

## Estados en `inventario.csv`

La columna `estado` se calcula automáticamente en [inventario.py](inventario.py) cada vez que se guarda [inventario.csv](inventario.csv):

| Estado | Significado |
|---|---|
| `archivada` | Preservada en Internet Archive y presente en `catalog/`. |
| `manual` | Supera el límite automático de 1 GB; requiere archivado manual. |
| `pendiente_archivar` | WFS activa con geometría válida y lista para archivar. |
| `pendiente_evaluar` | WFS activa aún sin muestra ni validación de geometría. |
| `descartada` | WFS activa con geometría inválida o con 3 o más errores de archivado. |
| `solo_wms` | Activa únicamente como servicio WMS (no descargable como vector WFS). |
| `inactiva` | Removida de su servidor o sin servicios activos, y no archivada. |
