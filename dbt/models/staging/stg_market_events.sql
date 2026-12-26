select
    cast(metric as varchar) as metric,
    cast(timestamp as timestamptz) as timestamp,
    cast(entity_type as varchar) as entity_type,
    cast(entity_id as varchar) as entity_id,
    cast(entity_name as varchar) as entity_name,
    cast(value as double) as value,
    cast(unit as varchar) as unit,
    cast(date as date) as event_date,
    cast(hour as integer) as hour,
    cast(technology as varchar) as technology,
    cast(is_holiday as boolean) as is_holiday,
    cast(region as varchar) as region,
    cast(retrieved_at as timestamptz) as retrieved_at
from read_parquet('{{ env_var("SILVER_PARQUET", "data/lakehouse/silver_parquet/market_events.parquet") }}')
