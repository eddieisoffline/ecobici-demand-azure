# Ingesta de viajes

Lleva los CSV mensuales de viajes a bronze. Primero combina los catálogos oficiales de datos abiertos; luego baja cada archivo, valida que sea del mes que dice y lo guarda tal cual con un manifiesto.

El código está en `src/ecobici/catalog.py` (catálogo) y `src/ecobici/trips_ingest.py` (bronze). Solo usa la biblioteca estándar y lo comparten la CLI y la Function desplegada. El respaldo entre catálogos está desplegado en la Function desde el 2026-11-17. Las reglas de formato están en [reglas_viajes.md](reglas_viajes.md).

## Catálogo

Principal por defecto: <https://ecobici.cdmx.gob.mx/en/open-data/> (`ECOBICI_TRIPS_CATALOG_URL`). Respaldo: <https://ecobici.cdmx.gob.mx/datos-abiertos/>.

**Respaldo entre idiomas (0.1.2, validado el 2026-11-10):** se consultan las dos páginas aunque la principal responda HTTP 200. Un mes ausente o con enlace inválido en una página puede resolverse con el enlace válido de la otra. Si ambas ofrecen enlaces válidos distintos para el mismo mes, gana la principal configurada y se registra la diferencia. Dentro de cada página se conserva la selección de versiones descrita abajo. También funciona con el español como principal o con la configuración inglesa anterior; un URL personalizado usa únicamente esa fuente.

Si una página falla o no contiene enlaces CSV, se registra una advertencia y se usa la otra. Si ninguna es utilizable, la ejecución falla; no informa que los datos estén al día. El respaldo no omite la validación del contenido del CSV ni cambia la idempotencia por sha256.

**Motivo y alcance:** el 2026-11-10 el inglés tenía 200 enlaces hasta septiembre y el español 201 hasta octubre. El nuevo lector encontró octubre aun con el inglés configurado como principal. El español también ofrece febrero de 2025 y URLs distintos para 2022-09, 2023-01, 2023-02 y 2024-05. Por eso se conserva el principal inglés por defecto: los cuatro meses mantienen su elección previa; febrero puede descubrirse como pendiente, pero su contenido todavía no se validó. La ejecución automática puede recuperar meses históricos ausentes desde el inicio configurado, además del mes nuevo.

**Estructura** (medida con la página del 2026-10-16):
- Los enlaces vienen en el HTML que manda el servidor, sin JavaScript.
- Hay 200 enlaces `<a href="/wp-content/uploads/AAAA/MM/<archivo>.csv">AAAA-MM</a>`, en un acordeón por año, uno por mes de 2010-02 a 2026-09. El `href` es relativo.
- La carpeta `uploads/AAAA/MM` es la fecha de subida a WordPress, no el mes de los datos.
- Algunos `<li>` traen `&nbsp;` después del enlace, y los más viejos traen `style` antes del `href`.

**Mes de cada enlace:**
1. Lo dice el **texto del enlace**.
2. El nombre del archivo lo confirma: se usa la expresión `(\d{4})[-_](\d{2})` y, si no aparece, el nombre del mes en español.
3. Si el texto y el nombre dicen meses distintos, el enlace se **marca** y no se baja.
4. Al final decide el contenido: el mes de llegada de los viajes.

Solo el nombre no basta. Cuatro archivos dentro del corte traen el mes en palabras: `ecobici_2024_enero.csv`, `datosabiertos_2023_octubre.csv`, `datosabiertos_2023_noviembre.csv` y `datos_abiertos_2023_diciembre.csv`.

**Nombres vistos:**

| Forma | Enlaces | Ejemplo |
| --- | --- | --- |
| `AAAA-MM.csv` | 166 | `2026-01.csv` |
| `AAAA-MM-mmm.csv` | 12 | `2010-02-feb.csv` |
| `ecobici_AAAA_MM.csv` | 10 | `ecobici_2023_03.csv` |
| `public_data_web_AAAA-MM.csv` | 3 | `public_data_web_2026-09.csv` |
| `datos_abiertos_AAAA_MM.csv` | 2 | `datos_abiertos_2024_04.csv` |
| mes en palabras | 4 | `ecobici_2024_enero.csv` |
| sufijos de WordPress al resubir (`_2`, `-1`, `-1-1`) | 3 | `public_data_web_2026-08_2.csv`, `2025-10-1.csv`, `datos_abiertos_2024_03-1-1.csv` |

**Problemas:**
- **Mes marcado en el catálogo inglés revisado el 2026-10-16:** 2025-02 apunta a `/2025/02/2025-01.csv`, el mismo URL que 2025-01, con el mismo tamaño (110,988,817 bytes) y las mismas primeras y últimas filas. El catálogo español revisado el 2026-11-10 sí ofrece un enlace cuyo nombre corresponde a febrero; la validación por contenido sigue siendo obligatoria.
- **Mes con dos enlaces en una misma página:** no había ninguno en la revisión del 2026-10-16. Si aparece, gana la subida más reciente (y, en la misma carpeta, el último de la página), y el otro se registra como problema.

## Comandos

```powershell
.venv\Scripts\python -m ecobici.cli catalog                       # estado de cada mes desde ECOBICI_TRIPS_FROM (no escribe)
.venv\Scripts\python -m ecobici.cli fetch-trips --month 2026-09   # un mes (se puede repetir --month)
.venv\Scripts\python -m ecobici.cli fetch-trips --new             # los nuevos o reemplazados desde ECOBICI_TRIPS_FROM
.venv\Scripts\python -m ecobici.cli ingest-trips --file RUTA.csv --month 2026-09   # carga manual (plan B)
```

**Estados de `catalog`:**
- `nuevo`: no hay nada en bronze.
- `al_dia`: el URL del catálogo ya está en el manifiesto más reciente.
- `reemplazado`: bronze tiene el mes, pero de otro URL. Un mes cargado a mano aparece así hasta que `--new` lo baja; si es el mismo archivo, sale `duplicate` y el URL se anota.
- `rechazado_antes`: ese URL ya se rechazó.
- `marcado`: el enlace apunta a otro mes.

**`fetch-trips --new`:**
- Baja `nuevo` y `reemplazado`, sin HEAD, y salta `rechazado_antes` y `marcado`.
- `ECOBICI_TRIPS_FROM` vale `2022-07` por defecto: el modelo usa solo el sistema nuevo, que arrancó el 2022-06-19.
- `--month` baja cualquier mes, aunque sea anterior.

Salen con 1 si algún mes quedó `failed` o `rejected`. Un `skipped` no es falla: un mes marcado sin alternativa válida no rompe por sí solo la corrida.

## Rutas en bronze

```
bronze/trips/month=AAAA-MM/sha256=<16 hex>/<nombre original>
bronze/trips/month=AAAA-MM/sha256=<16 hex>/manifest.json
bronze/trips/_rechazados/month=AAAA-MM/<AAAAMMDDTHHMMSSZ>.motivo.json
bronze/trips/_catalogo/date=AAAA-MM-DD/open-data.html.gz
```

- **Versiones:** cada versión de un mes va en su propia carpeta, por el sha256 del archivo. Un archivo reemplazado (`_2` o un ETag distinto) queda junto al anterior y nada se sobrescribe. Silver toma la versión más reciente de cada mes (mayor `ingested_at`).
- **Idempotencia:** si el manifiesto de ese sha256 existe, el resultado es `duplicate`. El manifiesto se escribe al final, después del CSV, así que si existe la versión está completa.
- **Mismos bytes desde otro origen** (otro URL o carga manual): no se guardan dos veces; se agrega el origen a `sources`.
- **Catálogo crudo:** la ruta del bloque anterior es la histórica. Desde 0.1.2 se guarda una copia por fuente y día en `bronze/trips/_catalogo/date=AAAA-MM-DD/source=<16 hex>/open-data.html.gz`, acompañada de `source.json` con el URL. El identificador son los primeros 16 caracteres del sha256 del URL. Las capturas anteriores se conservan; las páginas inglesa y española no se sobrescriben entre sí.
- **Rechazados:** solo el `.motivo.json` (motivo, origen, sha256, columnas, filas y meses de llegada), sin copiar el CSV, que sigue en la fuente y pesa hasta 148 MB.

**Campos del manifiesto:**
- `month`, `file_name`, `sources`, `uploaded` (carpeta de WordPress);
- `http` (`etag`, `last_modified`, `content_length`);
- `sha256`, `size_bytes`, `rows`, `malformed_rows`, `columns` (originales), `encoding`, `bom`, `line_ending`;
- `arrival_months` y `pickup_months` (conteos por mes);
- `ingested_at`, `ecobici_version`.

## Validación

Antes de escribir, en una sola lectura en streaming:
1. **UTF-8**, con o sin BOM.
2. **Encabezado** reconocido (ver [reglas_viajes.md](reglas_viajes.md)).
3. **Mes de llegada:** el más frecuente debe ser el declarado y cubrir al menos el 99 % de las filas. En los archivos medidos es el 100 %; el caso de 2025-02 daría ~0 %.
4. **Descarga completa:** si el servidor manda `Content-Length` y no coincide con lo recibido, el mes queda `failed`.

## Detección de cambios

El servidor (Apache) manda `ETag`, `Last-Modified` y `Content-Length`. Se verificó el 2026-10-16 con HEAD a `public_data_web_2026-09.csv`: `Content-Length` 96,389,507, igual a la muestra local.

`fetch-trips --month` sobre un mes cuyo URL ya está en bronze hace un HEAD y descarga solo si cambió alguno de esos tres. En la prueba real, repetir 2022-09 tardó 1.2 s y dio `duplicate` sin descargar.

## Volumen y tiempos (medidos el 2026-10-16)

| Concepto | Valor |
| --- | --- |
| Enlaces desde 2022-07 | 51 (50 archivos distintos, por 2025-02) |
| Tamaño total | 4.25 GB. Por mes, de 14 MB (2022-10) a 148 MB (2024-08) |
| Descarga | ~0.5 MB/s: 2022-09 y 2024-08 (166 MB) en 346 s. La carga completa tardaría unas 2.5 h |
| Validar y guardar 2024-08 (148 MB, 1.89 M filas) | 18 s con 167 MiB de memoria pico. El archivo ya en memoria pesa 141 MiB, porque el resto se lee en streaming |

`fetch-trips --new` baja un archivo a la vez y lo tiene completo en memoria mientras lo valida.

## Carga completa (2026-10-16) y revisión (2026-10-19)

`fetch-trips --new` bajó los 50 meses desde 2022-07 en 1 h 46 min (20:03-21:49 UTC). La revisión del 2026-10-19 encontró:
- **Estado de los meses:** con el catálogo guardado ese día (`month_states`, sin red), 50 `al_dia` y 1 `marcado` (2025-02).
- **Por mes:** una sola versión y su manifiesto, sin archivos `.tmp`.
- **Contra el manifiesto:** el sha256, el tamaño y el `Content-Length` coinciden. El 100 % de las llegadas son del mes declarado.
- **URL del catálogo:** está en `sources` en los 50 meses. En 2023-01, que se cargó a mano, `--new` agregó el URL sin volver a guardar el archivo.
- **Rechazos:** el único es la prueba de 2023-01 declarada como 2023-02.

El contenido de los archivos está en [reglas_viajes.md](reglas_viajes.md).

## Verificación del respaldo (2026-11-10)

Suite local: **329 pruebas aprobadas y 9 omitidas**, Ruff sin incidencias. Las pruebas sin red cubren catálogo desactualizado con HTTP 200, caída o página vacía en cualquiera de los idiomas, fallo de ambos, enlaces inválidos o distintos, rechazo del CSV de otro mes, idempotencia y escritura del CSV y su manifiesto desde la Function mediante ADLS simulado. El paquete local de la Function incluye el código revisado. No se modificó Terraform ni se ejecutó cómputo en Azure.

**Resultado recibido el 2026-11-11:** la CLI reportó octubre como `written`, con 1,599,384 filas y versión `4194edc05003f34c`, coincidentes con la validación local. Los cuatro avisos entre catálogos no impidieron la ingesta y no significan que se hayan cargado los meses avisados. La salida no identifica el backend, por lo que la presencia del manifiesto en ADLS sigue pendiente de comprobar. El cambio está en el commit local `95bfb7e`; CI y despliegue de la Function aún no se confirmaron.

**Confirmación posterior del mismo día:** la consulta del manifiesto de esa versión en `stecobicilakexxxxx/lake` devolvió `true`. Octubre queda confirmado en bronze de Azure. Después, la corrida completa `352711749063278` terminó en `SUCCESS` y cargó octubre en silver y gold ([despliegue.md](despliegue.md)).

## No verificado

- La ejecución del temporizador `trips_fetcher`: noviembre de 2026 ya estaba en bronze para la corrida del 2026-12-07, pero no se revisó su registro.
- El contenido de los cuatro URL alternativos observados. El de febrero de 2025 sí se validó y se cargó (1,745,620 viajes).
- Cambios futuros de estructura: si ninguna página contiene enlaces CSV, el lector falla explícitamente y queda disponible la ingesta manual.
