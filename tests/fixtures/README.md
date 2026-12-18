# Fixtures de prueba

Recortes pequeños (~32 KB) de datos reales de ECOBICI, elegidos para cubrir a propósito la deriva de esquema y los casos raros que el pipeline tiene que manejar. Los genera `tools/make_fixtures.py` a partir de `data/samples/` (no versionado) y las pruebas los usan sin red.

Fuente: ECOBICI (Ciudad de México). Viajes: datos abiertos en <https://ecobici.cdmx.gob.mx/en/open-data/>. Estado de estaciones: feed GBFS <https://gbfs.mex.lyftbikes.com/gbfs/gbfs.json> (operador declarado: BKT). **Ninguna de las dos fuentes declara licencia** (`license_url` vacío en `system_information`). Se usan con la atribución y las condiciones del [README](../../README.md#datos-licencia-y-atribución), y la licencia MIT del código no los cubre.

## Viajes (`trips/`)

Mismos nombres de archivo que la fuente. El mes declarado viene del catálogo (`catalog/`) y el nombre lo confirma.

- **Qué se conserva byte a byte**: el encabezado (BOM y comillas incluidos), el fin de línea de cada fila (CRLF en 2021-02, 2022-09, 2024-08 y 2026-09, LF en 2023-01) y las columnas de estación, fecha y hora, incluidas sus comillas.
- **Qué se anonimiza** (datos personales; nunca se publican a nivel viaje):
  - `Bici`: `10^(ancho-1) + n`, donde `n` es el número de fila del fixture, así se mantiene el ancho original.
  - `Edad_Usuario`: 25, 30, 35 o 40 en rotación, con el mismo formato (`30` o `30.0`).
  - `Genero_Usuario`: `?`, vacío y `NULL` se conservan porque son casos de formato. M, F y O se asignan en rotación entre las categorías que tiene ese archivo.
  - Si la columna venía entre comillas (2024-08), el valor sintético también.
- `test_personal_columns_are_synthetic` (en `tests/test_fixtures.py`) verifica la anonimización.

Cada regla toma las primeras `n` filas que la cumplen, en el orden del archivo. Una fila puede cubrir varios casos.

| Archivo | Formato | Casos incluidos |
| --- | --- | --- |
| `2021-02.csv` (14 filas) | UTF-8 con BOM, CRLF, `Ciclo_Estacion_Arribo` y `Fecha_Arribo`, IDs sin ceros, horas `H:MM:SS` | primeras filas; IDs de 1 y 2 dígitos; género vacío; 2 filas con `NULL` literal en los 6 campos de retiro (el arribo sí viene); más de 24 h con retiro del 31/01; retiro del 30/01; mismo origen y destino; últimas 2 filas |
| `2022-09.csv` (11 filas) | UTF-8 con BOM, CRLF, encabezado propio (`Genero_usuario`, `CE_retiro`, `Fecha_arribo`, …), fechas `dd/mm/aa`, IDs sin ceros | primeras filas (retiro 31/08/22); IDs de 1 y 2 dígitos; horas `MM:SS.f` sin la hora del día (39 % del archivo); `NULL` en los 6 campos de retiro; ID compuesto; `1000`; últimas 2 filas (también sin hora) |
| `2023-01.csv` (19 filas) | UTF-8 sin BOM, LF, `Ciclo_EstacionArribo` y `"Fecha Arribo"` (con espacio y comillas), horas con fracción de 4 dígitos, IDs con ceros (`040`) | retiros del 31/12/2022 que llegan el 01/01/2023; `33` sin cero (en el archivo `033` nunca aparece); IDs compuestos (`271-272`, `192-193`, …); `1000`; IDs de texto entre comillas (`"Kiosco Reciclar Fue CE-008"` en retiro y arribo, `"kiosco Buscar (tal vez CE-009)"`); género y edad `NULL`; menos de 1 min; más de 24 h; retiros del 30/12/2022; mismo origen y destino; últimas 2 filas |
| `2024-08.csv` (12 filas) | UTF-8 sin BOM, CRLF, **todo entre comillas salvo `Bici`**, `Ciclo_EstacionArribo` y `Fecha_Arribo` | primeras filas (retiro 31/07); género `?`; género y edad `NULL`; ID de texto `tag 2`; ID compuesto; `1000`; retiros del 28/07 y 18/07; últimas 2 filas |
| `public_data_web_2026-09.csv` (20 filas) | UTF-8 sin BOM, CRLF, `Ciclo_EstacionArribo` y `Fecha_Arribo`, edad decimal (`30.0`) | retiros del 31/08 que llegan en septiembre; género `?`; edad vacía; menos de 1 min; más de 24 h; retiros del 30/08, 29/08 y 10/02/2026; IDs compuestos en retiro y en arribo; mismo origen y destino; últimas 2 filas |

## GBFS (`gbfs/`)

Dos fotos del feed en español, tomadas el 2026-10-15: `station_status_1` (`last_updated` 1792109560 = 18:12:40 hora CDMX) y `station_status_2` (1792109882 = 18:18:02, 322 s después). Se usó el `station_information` de la misma hora.

- `gbfs.json` y `system_information.json` se copian tal cual.
- `station_information.json` y `station_status_{1,2}.json` se reducen a 14 estaciones. Fuera de `data.stations` todo queda intacto, y dentro de cada estación no cambia ningún valor. Se reserializan con sangría de 2 espacios.

| Caso | station_id (short_name) |
| --- | --- |
| Primeras 4 estaciones conocidas de los viajes 2026-09 del fixture | 298 (`028`), 290 (`258`), 184 (`030`), 565 (`530`) |
| `short_name` compuesto (estación doble) que aparece en los viajes | 104 (`107-108`) |
| Vacía y rentando | 10 (`438`) |
| Llena y recibiendo | 94 (`447`) |
| `is_renting = 0` | 78 (`300`) |
| `last_reported` de hace más de 1 h, rentando | 15 (`094`) |
| `last_reported` más viejo de la foto | 626 (`699`) |
| Bicis y anclajes deshabilitados | 62 (`306`) |
| Cambió de bicis entre las dos fotos | 7 (`483`) |
| Unión falsa: el `station_id` de una es el `short_name` de otra | 100 (`105`) y 99 (`100`) |

El último caso demuestra el error de unir viajes con GBFS por `station_id`. El viaje con estación `100` es la estación 99, pero `station_id = 100` trae la 105. A propósito, varios IDs de los viajes no están en este `station_information`: así se prueban los IDs desconocidos.

En las 677 estaciones de ambas fotos completas se cumple la identidad bicis disponibles + bicis deshabilitadas + anclajes disponibles + anclajes deshabilitados = capacidad.

`station_keys.csv` (6.8 KB) trae las 677 parejas `station_id`,`short_name` del `station_information` completo de la misma hora. La columna `in_trips_2026_09` vale 1 si el `short_name` sale como estación de retiro o de llegada en `public_data_web_2026-09.csv` completo (676 de 677). Son solo IDs públicos del feed, sin viajes.

Sirve para la prueba del contrato `join.station_key`. Por `short_name` coinciden los 676 IDs de los viajes. Por `station_id` coinciden 537, y 535 de esos apuntan a otra estación. La prueba necesita las 677 estaciones; los JSON de arriba solo traen 14.

## Catálogo (`catalog/`)

`open-data.html` es un recorte de la página de datos abiertos tal como la mandó el servidor el 2026-10-16. Conserva solo el acordeón de enlaces: el markup de cada año y de cada `<li>` queda byte a byte, y el esqueleto html/head/body es mínimo. Trae 19 de los 200 enlaces:

- los meses de los fixtures de viajes (2021-02, 2022-09, 2023-01, 2024-08 y 2026-09);
- cada forma de nombre: `AAAA-MM`, `AAAA-MM-mmm`, `ecobici_`, `public_data_web_`, `datos_abiertos_`, mes en palabras (`ecobici_2024_enero`, `datosabiertos_2023_octubre`, `datos_abiertos_2023_diciembre`) y los sufijos `_2`, `-1` y `-1-1`;
- 2025-01 y 2025-02, que apuntan al mismo archivo;
- 2022-06 y 2022-07, a los lados del corte `ECOBICI_TRIPS_FROM`;
- un `<li>` con `&nbsp;` después del enlace y uno con `style` antes del `href`;
- los títulos de año (`<a href="">2026</a>`), que no son CSV.

## Regenerar

Requisitos en `data/samples/`:

- Los 5 CSV: `2021-02.csv`, `2022-09.csv`, `2023-01.csv`, `2024-08.csv` y `public_data_web_2026-09.csv`. Los de 2022-09 y 2024-08 se bajaron con `ecobici fetch-trips --month` y se copiaron de `data/lake/bronze/trips/` (sha256 en el manifiesto).
- `open-data.html`: la página guardada con `curl.exe -sSL -o data/samples/open-data.html https://ecobici.cdmx.gob.mx/en/open-data/`.
- En `data/samples/gbfs/`: `gbfs.json`, `system_information.json`, `station_information.json`, `station_status_1.json` y `station_status_2.json`.

```powershell
.venv\Scripts\python tools/make_fixtures.py
```

Es determinista: con las mismas muestras, `git diff` queda vacío. `ECOBICI_REGEN_FIXTURES=1` activa la prueba que lo comprueba (~40 s). Si se cambian las muestras GBFS y falta algún caso, el script falla y dice cuál.
