# Lakehouse del mercado eléctrico colombiano

Proyecto local de ingeniería de datos sobre el mercado mayorista de energía de Colombia. Descubre el catálogo de XM en tiempo de ejecución, descarga datos históricos por lotes respetando los límites de consulta, conserva las respuestas en bronze, normaliza eventos a Delta Lake silver y prepara modelos gold con dbt-duckdb. Redpanda permite reproducir registros históricos por Kafka.

XM no ofrece aquí un flujo público de eventos en tiempo real: Kafka es una simulación de reproducción. NOAA CPC aporta el Oceanic Niño Index (ONI) por temporadas. Las relaciones estadísticas del proyecto son descriptivas y no prueban causalidad.

Consulte [README.md](README.md) para fuentes, métricas verificadas, arquitectura, comandos y limitaciones. No se incluyen resultados numéricos hasta ejecutar una carga y un análisis reales.
