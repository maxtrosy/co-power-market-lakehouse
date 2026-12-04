select metric, timestamp, entity_id, count(*) as duplicate_rows
from {{ ref('stg_market_events') }}
group by metric, timestamp, entity_id
having count(*) > 1
