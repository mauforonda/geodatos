# Pipeline de datos

Esta carpeta contiene los scripts que monitorean geoservidores de Bolivia, deciden qué capas vectoriales archivar, las preservan en Internet Archive y mantienen actualizado el catálogo en [`catalog/`](../catalog/).

Todo el estado del proceso vive en dos archivos:

- [fuentes.json](fuentes.json): directorio de geoservidores monitoreados y qué servicios (WMS y WFS) responden en cada uno.
- [inventario.csv](inventario.csv): tabla única con una fila por capa `(geoserver, nombre)` que registra su situación actual en la columna `estado`.

## Cómo fluye una colección de capas

Desde que se registra un geoservidor hasta que sus capas aparecen en la página pública, el proceso pasa por cinco etapas automáticas en GitHub Actions.

### 1. Alta y mantenimiento de la fuente

Un geoservidor nuevo se agrega a [fuentes.json](fuentes.json) de forma manual o con [probar_candidato.py](probar_candidato.py), que verifica si sus servicios WMS y WFS responden con capas. Si una fuente solo se quiere monitorear sin archivar sus capas automáticamente, se agrega `"archivar": false` en su entrada.

Cada sábado, [reparar.py](reparar.py) ([workflow](../.github/workflows/reparar_directorio.yml)) revisa las fuentes con servicios marcados como caídos y los reactiva si volvieron a responder.

### 2. Descubrimiento diario

Una vez al día, [descubrir.py](descubrir.py) ([workflow](../.github/workflows/actualizar.yml)) consulta el listado de capas de cada fuente activa, descarta capas de prueba por defecto de GeoServer y enriquece títulos y descripciones con [metadatos.py](metadatos.py).

Cada corrida registra disponibilidad y errores en [logs/descubrir.csv](logs/descubrir.csv). Si un servicio falla diez días seguidos, se deshabilita en [fuentes.json](fuentes.json) hasta que vuelva a responder. En [inventario.csv](inventario.csv):

- Las capas nuevas en un servidor ya conocido reciben la fecha del día en `fecha_encontrado`. Las de un servidor consultado por primera vez entran sin esa fecha, porque no se sabe cuándo fueron publicadas.
- Las capas que solo ofrecen imágenes quedan en estado `solo_wms`. Las vectoriales pasan a `pendiente_evaluar`.
- Si una capa desaparece de un servidor que sí respondió, recibe `fecha_removido` y pasa a `inactiva` (salvo que ya esté archivada).

### 3. Evaluación

A continuación, en el mismo workflow diario, [evaluar.py](evaluar.py) actualiza para todas las capas cuántas fallas recientes tuvo su servidor y el área aproximada de su extensión.

Solo para las capas vectoriales activas que aún no fueron archivadas ni validadas, consulta el servidor para contar sus entidades y descargar una pequeña muestra. Con esa muestra estima el tamaño total y verifica que las coordenadas sean válidas:

- Si las coordenadas son válidas, la capa pasa a `pendiente_archivar`.
- Si no lo son, pasa a `descartada`.

### 4. Archivado y catalogación

Cada seis horas, [archivar.py](archivar.py) ([workflow](../.github/workflows/archivar.yml)) archiva capas pendientes priorizando servidores más inestables, capas con descripción, menor tamaño estimado y mayor cobertura. Si una capa supera 1 GB, queda marcada como `manual` y se omite del proceso automático.

Para cada capa elegida, el script:

1. Descarga todas las entidades por WFS en GeoJSON.
2. Convierte los datos a GeoParquet en longitud y latitud con índice de extensión espacial ([geoparquet.py](geoparquet.py)). Si las coordenadas no coinciden con el sistema declarado por el servidor, [crs.py](crs.py) intenta inferir el sistema correcto dentro de Bolivia.
3. Perfila las columnas, rangos, categorías y un hash de contenido para generar `datapackage.json` ([paquete_datos.py](paquete_datos.py)).
4. Genera teselas vectoriales PMTiles para visualización rápida ([teselas.py](teselas.py)), salvo en capas sin geometrías o demasiado grandes.
5. Compone una imagen de vista previa (`cover.png`) con [componer_mapa.py](componer_mapa.py) (o desde el GeoParquet con [componer_mapa_geojson.py](componer_mapa_geojson.py) si el servicio de mapas falla), descarga la leyenda (`legend.png`) y extrae una fila de ejemplo (`sample.json`).
6. Sube el paquete completo a Internet Archive y guarda en [`catalog/`](../catalog/) únicamente los metadatos livianos (`collection.json`, `datapackage.json` y `sample.json`).
7. Reconstruye los catálogos STAC y [catalog/index.csv](../catalog/index.csv) con [stac.py](stac.py), marca la capa como `archivada` en [inventario.csv](inventario.csv) y registra la corrida en [logs/archivar.csv](logs/archivar.csv).

#### Reparación y migración histórica

[reparar_archivo.py](reparar_archivo.py) ([workflow](../.github/workflows/reparar_archivo.yml)) corre cada seis horas en bloques controlados y guarda avances por lote. Cumple tres tareas sobre capas ya archivadas:

- `huerfanas`: resincroniza con Internet Archive carpetas presentes en `catalog/` que no figuran como archivadas en [inventario.csv](inventario.csv).
- `archivo`: completa en una sola descarga y una sola subida lo que le falte a una capa archivada (normalización, teselas PMTiles, vista previa `cover.png`, `sample.json` o metadatos del catálogo).
- `geobolivia_2021`: migra las capas históricas de [catalog/geobolivia_2021/catalogo.csv](../catalog/geobolivia_2021/catalogo.csv) al mismo formato que el resto del catálogo y las incorpora a [inventario.csv](inventario.csv).

### 5. Publicación

Una vez al día y en cada cambio manual a `master`, [publicar.yml](../.github/workflows/publicar.yml) ejecuta [web/construir.py](../web/construir.py), que empaqueta los índices para el visor y publica el sitio en GitHub Pages.

## Estados en `inventario.csv`

La columna `estado` se recalcula en [inventario.py](inventario.py) cada vez que se guarda [inventario.csv](inventario.csv):

| Estado | Significado |
|---|---|
| `archivada` | Preservada en Internet Archive y listada en `catalog/`. |
| `manual` | Supera el límite automático de 1 GB; requiere archivado manual. |
| `pendiente_archivar` | Vectorial activa con geometría válida, en cola para archivarse. |
| `pendiente_evaluar` | Vectorial activa aún sin estimación de tamaño ni validación. |
| `descartada` | Vectorial activa con geometría inválida o con demasiados errores de archivado. |
| `solo_wms` | Disponible solo como imagen WMS, no descargable como vector. |
| `inactiva` | Retirada de su servidor o sin servicios activos, y no archivada. |
