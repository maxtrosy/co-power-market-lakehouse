# Lakehouse del mercado eléctrico colombiano

[![CI](https://github.com/maxtrosy/co-power-market-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/maxtrosy/co-power-market-lakehouse/actions/workflows/ci.yml)

[English](README.md) · **Español**

Proyecto de ingeniería de datos de punta a punta sobre el mercado mayorista de energía de Colombia. Descarga unos 12 años de datos públicos de la API de XM, guarda las respuestas crudas en una capa **bronze**, las fusiona de forma idempotente en una tabla **silver de Delta Lake**, construye marts **gold** con **dbt-duckdb** y responde dos preguntas con el resultado: *¿cómo se relacionan los episodios de El Niño con el precio de bolsa?* y *¿qué tan bien se puede predecir la demanda de la próxima semana?*

> XM publica APIs de consulta, no un flujo público en tiempo real; la ruta de Kafka (Redpanda) es una **reproducción** explícita de eventos históricos. Los hallazgos son correlaciones descriptivas, no afirmaciones causales.

## Resultados de una ejecución real

Datos descargados el 2026-12-03/04 y procesados el 2026-12-25 con los comandos de [README.md](README.md#reproduce-the-run). Las cifras completas están en [`docs/analysis_results.json`](docs/analysis_results.json).

| Etapa | Resultado medido |
|---|---|
| Ingesta | 846 ventanas de consulta (≤31 días, según el catálogo) para 6 métricas, 2015-01-01 → 2026-11-30, **0 ventanas fallidas**, 8 min 14 s |
| Bronze | 48 MB de JSON crudo con metadatos de la consulta, id de ejecución y hora de descarga |
| Silver (Delta Lake) | **618.265 eventos**, 0 claves naturales duplicadas (`metric, timestamp, entity_id`), 0 días faltantes, construida en **15 segundos** |
| Gold (dbt-duckdb) | 8 modelos, 1 tabla de referencia y 25 pruebas de datos: `dbt build` con 0 errores |
| Calidad de código | 46 pruebas pytest, ruff, mypy (strict en `src/`), CI con GitHub Actions |

### 1. De 45 minutos a segundos

La primera versión partía silver por métrica y **día**, y hacía un `MERGE` por cada ventana descargada. Un día de una métrica horaria son 24 filas, así que la tabla terminó en 26.120 archivos de unas 24 filas, y ninguna fusión podía saltarse ninguno: la última recorrió 26.100 archivos para insertar 288 filas. Además, cada día volvía a fusionar toda la historia.

| | Primera versión | Ahora |
|---|---|---|
| Partición | métrica, día | métrica, año |
| Construcción completa desde bronze | 44,6 min (846 fusiones) | **15 s** (un solo commit) |
| Ejecución diaria | toda la historia otra vez | solo ventanas nuevas o cambiadas; una ventana corregida tarda **entre 1 y 1,5 s** |
| Archivos en la versión actual | 26.120 | **72** |
| Tamaño en disco | 236 MB | **6,2 MB** |

La primera columna sale del registro de transacciones de la tabla original. La segunda se midió en un contenedor limitado a tres núcleos, donde la primera versión no era más rápida (545 fusiones tardaron 33 minutos). Las dos versiones tienen las mismas 618.265 filas; el único valor que cambió es el porcentaje de los embalses, cuya unidad estaba mal.

### 2. El Niño y el precio de bolsa

![Precio real medio mensual e índice ONI](docs/img/monthly-price-oni.png)

Los precios están en **pesos constantes de noviembre de 2026**, ajustados con el IPC del DANE.

- En 142 meses, el precio real de bolsa y el Oceanic Niño Index de NOAA tienen una correlación de Pearson de **r = 0,58, con un intervalo del 95 % entre 0,17 y 0,76**. El intervalo es amplio porque un mes se parece al anterior y solo hay cinco episodios cálidos; se calcula remuestreando bloques de 12 meses. En pesos nominales r es 0,51: la inflación escondía parte de la relación, no la creaba.
- No depende de un solo episodio: al quitar cada El Niño por turnos, r queda entre 0,46 y 0,61.
- Los datos son coherentes con la explicación física. En un país que se mueve sobre todo con hidroeléctricas, El Niño viene con ríos bajos (ONI y aportes: **r = −0,53**, y −0,66 tres meses después), y los ríos bajos vienen con precios altos (aportes y precio: **r = −0,63**).

| Fase ENSO | Meses | Precio real medio | Precio real mediano | Aportes de los ríos |
|---|---|---|---|---|
| Cálida (El Niño) | 52 | **625 COP/kWh** | 538 | 77 % de lo normal |
| Neutral | 59 | 321 COP/kWh | 233 | 104 % de lo normal |
| Fría (La Niña) | 31 | 272 COP/kWh | 244 | 110 % de lo normal |

Esto describe doce años de datos. No es una estimación causal, y uno de los dos meses más caros (octubre de 2024) ocurrió con ONI neutral.

### 3. Embalses y precio

![Precio diario según el nivel de los embalses](docs/img/reservoir-vs-price.png)

En 4.352 días la relación existe, pero es floja (Spearman **−0,34** entre el precio real y el nivel en porcentaje). El precio mediano pasa de 515 COP/kWh con los embalses por debajo del 40 % a 170 COP/kWh por encima del 80 %, con mucha dispersión en todos los niveles.

### 4. Demanda a una semana

Demanda nacional por hora, predicha con datos de al menos 168 horas antes, sobre 20.904 horas de julio de 2024 a noviembre de 2026 que el modelo nunca había visto.

| Método | MAE (GWh) | Error, todas las horas | Error, festivos |
|---|---|---|---|
| Misma hora de la semana anterior | 0,328 | 3,4 % | 10,7 % |
| Media de esa hora en las 4 semanas anteriores | 0,315 | 3,3 % | 11,2 % |
| **Gradient boosting con rezagos, nivel y calendario** | **0,215** | **2,2 %** | **2,8 %** |

El modelo reduce un 35 % el error absoluto de la referencia semanal. Los festivos son el 5 % de las horas y el 30 % de esa mejora; el resto viene de los días normales. La primera versión del proyecto mostraba lo contrario (17,2 % frente a 3,8 %) porque el modelo solo veía el calendario y no podía seguir una demanda que creció cerca del 27 % entre 2015 y 2025.

### Qué estaba mal antes

- **Días saltados.** La carga incremental empezaba dos días antes de *hoy*, no donde se habían quedado los datos: tras dos meses sin ejecutarse habría dejado un hueco.
- **Días publicados a medias.** El 4 de diciembre XM ya tenía las 24 horas del 30 de noviembre, pero solo una cuarta parte de la demanda normal. Ahora se releen 31 días, y los días incompletos se marcan y se dejan fuera de la predicción.
- **Unidades.** Columnas en GWh llamadas `_kwh`, y el porcentaje de los embalses guardado como fracción (0,67) con la etiqueta `%`.
- **Archivos viejos que pisaban a los nuevos.** Ahora gana siempre la última descarga.
- **Mensajes válidos en la cola de errores de Kafka** cuando lo que fallaba era la escritura de la tabla.

## Arquitectura y uso

La arquitectura (diagrama y tabla por capa), los comandos para reproducir la ejecución, la estructura del proyecto, las fuentes y las limitaciones están en [README.md](README.md). Las decisiones de diseño están en [`docs/decisions.md`](docs/decisions.md) y el diccionario de datos en [`docs/data_dictionary.md`](docs/data_dictionary.md).

## Licencia

MIT; ver [LICENSE](LICENSE).
