# Lakehouse del mercado eléctrico colombiano

[![CI](https://github.com/maxtrosy/co-power-market-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/maxtrosy/co-power-market-lakehouse/actions/workflows/ci.yml)

[English](README.md) · **Español**

Proyecto de ingeniería de datos de punta a punta sobre el mercado mayorista de energía de Colombia. Descarga unos 12 años de datos públicos de la API de XM, guarda las respuestas crudas en una capa **bronze**, las fusiona de forma idempotente en una tabla **silver de Delta Lake**, construye marts **gold** con **dbt-duckdb** y responde una pregunta con el resultado: *¿cómo se relacionan los episodios de El Niño con el precio de bolsa?*

> XM publica APIs de consulta, no un flujo público en tiempo real; la ruta de Kafka (Redpanda) es una **reproducción** explícita de eventos históricos. Los hallazgos son correlaciones descriptivas, no afirmaciones causales.

## Resultados de una ejecución real

Medidos el 2026-12-03/04 con los comandos de [README.md](README.md#reproduce-the-run). Las cifras completas están en [`docs/analysis_results.json`](docs/analysis_results.json).

| Etapa | Resultado medido |
|---|---|
| Ingesta | 846 ventanas de consulta (≤31 días, según el catálogo) para 6 métricas, 2015-01-01 → 2026-11-30, **0 ventanas fallidas**, 8 min 14 s |
| Bronze | 48 MB de JSON crudo con metadatos de la consulta, id de ejecución y hora de descarga |
| Silver (Delta Lake) | **618.265 eventos**, 0 claves naturales duplicadas (`metric, timestamp, entity_id`), 0 valores nulos |
| Gold (dbt-duckdb) | 5 modelos y 6 pruebas de datos: `dbt build` PASS=11, ERROR=0 |
| Calidad de código | 17 pruebas pytest, ruff, mypy (strict en `src/`), CI con GitHub Actions |

### 1. El Niño y el precio de bolsa

![Precio medio mensual vs ONI](docs/img/monthly-price-oni.png)

- En 142 meses, el precio medio mensual de bolsa y el Oceanic Niño Index de NOAA tienen una correlación de Pearson de **r = 0,51** sin rezago. Se mantiene entre 0,45 y 0,51 con desfases de hasta 2 meses en cualquier dirección y baja a 0,10–0,25 a ±6 meses.
- Agrupando por fase ENSO oficial (±0,5 °C sostenido al menos 5 temporadas): precio medio de **441 COP/kWh en meses de El Niño** (52 meses), 251 en meses neutrales (59) y 189 en meses de La Niña (31).
- Advertencias: los precios son **nominales** (sin ajustar por inflación), la ventana tiene cinco episodios cálidos de intensidad muy distinta (2015–16, 2018–19, 2019–20, 2023–24 y el de 2026) y el mayor pico mensual (octubre de 2024) ocurrió con ONI neutral.

### 2. Embalses y precio

![Energía embalsada diaria vs precio](docs/img/reservoir-vs-price.png)

En 4.352 días, la energía útil embalsada total y el precio medio diario tienen una correlación lineal débil (**r = −0,12**). La tendencia LOWESS baja levemente y los precios más altos se concentran en niveles medios de embalse.

### 3. Línea base de pronóstico de demanda

Partición cronológica 80/20 sobre la demanda horaria nacional (entrenamiento 83.558 horas; prueba 20.890 horas, del 2024-07-13 al 2026-11-30):

| Modelo | MAE (GWh/h) | MAPE |
|---|---|---|
| Ingenuo estacional (misma hora, semana anterior) | **0,337** | **3,8%** |
| Gradient boosting con variables de calendario | 1,663 | 17,2% |

El modelo solo de calendario pierde claramente frente a la línea base semanal: la demanda anual creció cerca de 27% entre 2015 y 2025 y un modelo de árboles sin rezagos ni nivel no extrapola esa tendencia. El siguiente paso es agregar variables de rezago y tendencia.

## Arquitectura y uso

La arquitectura (diagrama y tabla por capa), los comandos para reproducir la ejecución, la estructura del proyecto, las fuentes y las limitaciones están en [README.md](README.md). Las decisiones de diseño están en [`docs/decisions.md`](docs/decisions.md) y el diccionario de datos en [`docs/data_dictionary.md`](docs/data_dictionary.md).

## Licencia

MIT; ver [LICENSE](LICENSE).
