# Reglas de los CSV de viajes

Formato de los archivos mensuales de ECOBICI y cómo se normalizan. El código está en `src/ecobici/trips.py`:
- `canonical_header` y `profile_csv` usan la biblioteca estándar y validan en la ingesta;
- `read_trips` usa pandas y deja las reglas que silver repite en Spark.

## De dónde sale lo medido (2026-10-16)

- **Encuesta:** los primeros y los últimos 16 KB de los 51 enlaces desde 2022-07, con peticiones `Range`. De cada uno se vio el encabezado, el BOM, el fin de línea, si es UTF-8, las primeras y últimas filas y el tamaño.
- **Archivos completos:** 2021-02, 2022-09, 2023-01, 2024-08 y 2026-09.
- **Revisión completa (2026-10-19):** los 50 archivos de bronze desde 2022-07 (67,785,857 viajes, 4.25 GB), leídos con `read_trips` por bloques. Los resultados están en "Problemas conocidos por mes" y en "Revisión de los 50 meses".

Los contratos de datos ([contratos.md](contratos.md)) convierten estas revisiones en pruebas que corren con cada carga.

## Encabezados y formato por periodo

| Meses | Encabezado (lo que cambia) | Formato |
| --- | --- | --- |
| 2021-02 (sistema anterior) | `Ciclo_Estacion_Arribo`, `Fecha_Arribo` | BOM, CRLF, IDs sin ceros a la izquierda |
| 2022-07 | `Ciclo_Estacion_Arribo`, `Fecha_Arribo` | CRLF, IDs sin ceros |
| 2022-08 | `Ciclo_EstacionArribo`, `Fecha Arribo` (con espacio, sin comillas) | CRLF, IDs sin ceros |
| 2022-09 | `Genero_usuario,Edad_usuario,Bici,CE_retiro,Fecha_retiro,Hora_retiro,CE_arribo,Fecha_arribo,Hora_arribo` | BOM, CRLF, fechas `dd/mm/aa`, horas `MM:SS.f` (ver abajo) |
| 2022-10 a 2024-07, salvo 2024-04 | `Ciclo_EstacionArribo`, `"Fecha Arribo"` | LF; 2023-01 y 2023-02 con fracción de 4 dígitos (`23:58:00.7540`) |
| 2024-04 y 2024-10 a 2026-09 | `Ciclo_EstacionArribo`, `Fecha_Arribo` | LF; desde 2026-06, CRLF y edad decimal (`30.0`) |
| 2024-08 y 2024-09 | igual, pero **todo entre comillas** salvo `Bici` | CRLF, 148 y 145 MB |

Todos los pedazos de la encuesta son UTF-8. Solo 2021-02 y 2022-09 traen BOM. Un archivo que no sea UTF-8 se rechaza con el motivo, sin adivinar el encoding.

## Columnas

Los encabezados se llevan a 9 nombres canónicos con un mapa explícito (`COLUMN_ALIASES`). No se compara sin distinguir mayúsculas ni se adivina: una columna desconocida, una que falte o una repetida es `SchemaError` con su nombre, y el archivo se rechaza.

| Canónico | Alias medidos |
| --- | --- |
| `Genero_Usuario` | `Genero_usuario` (2022-09) |
| `Edad_Usuario` | `Edad_usuario` (2022-09) |
| `Bici` | (sin alias) |
| `Ciclo_Estacion_Retiro` | `CE_retiro` (2022-09) |
| `Fecha_Retiro` | `Fecha_retiro` (2022-09) |
| `Hora_Retiro` | `Hora_retiro` (2022-09) |
| `Ciclo_Estacion_Arribo` | `Ciclo_EstacionArribo` (2022-08 en adelante), `CE_arribo` (2022-09) |
| `Fecha_Arribo` | `Fecha Arribo` (2022-08 a 2024-07), `Fecha_arribo` (2022-09) |
| `Hora_Arribo` | `Hora_arribo` (2022-09) |

## Normalización (`read_trips`)

Salida: una fila por viaje con estas columnas.

| Columna | Tipo |
| --- | --- |
| `gender` | texto |
| `age` | `Int64` |
| `bike_id` | texto |
| `pickup_station` | texto |
| `pickup_at` | fecha y hora |
| `dropoff_station` | texto |
| `dropoff_at` | fecha y hora |

- **Nulos:** `NULL` literal y vacío son nulo en cualquier columna. 2021-02 trae filas con `NULL` en los 6 campos de retiro y el arribo completo. En 2022-07, la última fila trae `NULL` en el género y vacíos en la edad, la bici y los campos de retiro.
- **IDs de estación:**
  - Los numéricos de 1 o 2 dígitos se rellenan a 3 (`40` → `040`, `33` → `033`). El `short_name` del GBFS usa 3 dígitos: tiene `033` y no `33`.
  - Se quedan como vienen:
    - los de 3 o más dígitos (`390`, `1000`, `1002`);
    - las estaciones dobles (`271-272`), que no se parten ni se rellenan;
    - los kioscos de texto (`Kiosco Reciclar Fue CE-008`, `tag 2`).
  - Un ID que no existe en el GBFS no es error aquí: lo cuentan los contratos.
- **Fechas:** `dd/mm/aaaa`, y `dd/mm/aa` en 2022-09, que se lee como `20aa`.
- **Horas:**
  - Se aceptan `H:MM:SS` y `HH:MM:SS`.
  - La fracción de segundo se descarta (`23:58:00.7540` → `23:58:00`).
  - Una hora que no tiene esa forma deja la fecha y hora en nulo.
- **Zona horaria:** hora local de CDMX, sin zona. CDMX dejó el horario de verano el 2022-10-30; en 2022-07 a 2022-10 regía UTC−5. Para unir con el GBFS, que va en UTC, silver convierte con la base de zonas horarias (`America/Mexico_City`), no con −6 fijo.
- **Edad:**
  - `30` y `30.0` se leen como 30.
  - Un valor no entero o no numérico es nulo.
  - No se filtra por rango: 2024-08 tiene 50 edades de 3 dígitos (p. ej. 102), y eso es tarea de los contratos.
- **Género:** se conserva tal cual (`M`, `F`, `O`, `?`). El `?` ya aparece en 2024-08 y en 2026.
- **Datos personales:** género, edad y bici salen de esta función, pero silver los quita. Nunca se publican a nivel viaje.

## Asignación al mes

El archivo de un mes trae los viajes que **llegaron** ese mes:
- en los 5 archivos completos, el 100 % de las llegadas son del mes;
- en los 51 de la encuesta, la primera y la última fila también lo son.

La ingesta exige que el mes de llegada más frecuente sea el declarado y cubra al menos el 99 % de las filas. Los retiros pueden ser de meses anteriores: en 2024-08 hay 192 de julio y 10 más viejos, uno de 2022-08. Por eso la demanda por hora de retiro del último día de un mes necesita el archivo del mes siguiente.

## Problemas conocidos por mes

- **2022-09:** 129,541 de 332,614 viajes (39 %) tienen la hora como `MM:SS.f` (`47:14.4`), sin la hora del día, en retiro y en arribo.
  - Son exactamente las filas con ID de bici de 7 dígitos: parece una parte del archivo que pasó por Excel.
  - La fecha sí está. Esos viajes sirven para la demanda diaria y no para la horaria.
- **2022-07 a 2022-09, IDs que ya no existen en el GBFS:**
  - Entre el 5 y el 7 % de los extremos (retiro o llegada), según el mes, usan IDs que no están en el GBFS actual.
  - Del 82 al 89 % de esos son una mitad de una estación doble de hoy (`271` y `272` → `271-272`; son 12 dobles y 18 a 19 IDs).
  - El resto son 9 estaciones que ya no aparecen (`350`, `379`, `400`, `403`, `408`, `410`, `418`, `431`, `435`).
  - Desde 2022-10 ya se usan los IDs dobles.
  - Decisión del 2026-10-19: silver convierte cada mitad a su doble (`ecobici.trips.double_station_halves`, [silver.md](silver.md)).
- **2022-08:**
  - 10,039 viajes de más de 24 h (8,301 de más de 7 días). Son los 7,002 retiros de mayo a julio de 2022: 874 de mayo y 2,120 de junio, antes del arranque del sistema (2022-06-19). Llegan entre el 1 y el 10 de agosto, en horario normal.
  - Además, 2 líneas repetidas exactas.
  - Silver debe descartar o marcar las duraciones fuera de rango. En los demás meses hay de 14 a 95 viajes de más de 24 h.
- **2024-05 (confirmado el 2026-10-19):** 969,184 viajes, con llegadas solo del 1 al 15 de mayo (15 de 31 días). La demanda del 16 al 31 de mayo de 2024 no existe en la fuente.
- **2025-02:** no tiene archivo propio, porque su enlace apunta a `2025-01.csv`. Lo marca el catálogo (`docs/ingesta_viajes.md`).

## Revisión de los 50 meses (2026-10-19)

- **Filas:** `read_trips` leyó en cada mes las mismas filas que dice el manifiesto. No hay filas malformadas.
- **Huecos y nulos:**
  - Fechas nulas solo en 2022-09 (las horas `MM:SS.f`) y en 4 filas `NULL` de 2022-07.
  - Estaciones nulas solo en esas filas `NULL`: 4 en 2022-07 y 9 en 2022-09.
  - No hay duraciones negativas.
- **Días:** todos los meses tienen llegadas todos los días, salvo 2024-05. Los días con menos del 30 % de la mediana del mes son el 25 de diciembre y el 1 de enero.
- **Duplicados:** solo las 2 líneas de 2022-08.
- **Horario del servicio:** entre las 00:30 y las 05:00 casi no hay retiros. En 2026-09 y 2024-04 solo hay de 16 a 21 rezagados en la media hora que empieza a las 00:30. Una estación vacía en esa franja no es desabasto.
  - **Excepciones** (gold, 2026-10-20, los 50 meses): 2,899 retiros entre la 01:00 y las 04:59.
    - 2,720 son de abril de 2023, casi todos a la 01 h y en fines de semana (el 15, 16, 22, 23 y 29).
    - 169 son de julio y agosto de 2026, a las 04 h.
    - El resto, menos de 5 por mes.
    - No se sabe por qué; puede ser un horario extendido esos días (sin verificar). Gold los cuenta y la bandera `is_service_hour` los marca.
- **IDs fuera del GBFS desde 2022-10:** menos del 0.1 % de los extremos por mes. Son de cuatro tipos:
  - `1000` y `1002`;
  - kioscos de texto (`Kiosco ...`, `CE-642`);
  - estaciones temporales: `Temporal - 2da Sección Bosque Chapultepec` en 2025-04 y `Temporal 1` a `Temporal 4` de 2026-04 a 2026-07, hasta 942 viajes en un mes;
  - `4422222`, con 665 viajes en 2023-12.
- **Viajes cortos y edades:** los viajes de menos de 1 min van de 0 a 260 por mes. Las edades mayores de 90 van de 0 a 327 por mes; se eliminan en silver.
- **Género:** `?` aparece desde 2023-03, con muy pocos casos hasta 2024-08 y 871,582 en total.
- **Retiros de otro mes:** de 23 a 357 por mes, salvo dos casos.
  - En 2026-09, 93 de 101 son del 31/08 y llegan después de las 00:00. Los otros meses no se desglosaron.
  - 2022-08, ya descrito arriba.
  - 2026-07: 804, de los que 790 son del 30/06 y 758 llegan entre las 00:00 y la 01:00 del 1 de julio. También son cruces de medianoche, solo que más.
- **Fin de archivo:** 2022-08, 2022-09 y 2026-06 no terminan en salto de línea, pero su última fila está completa.
