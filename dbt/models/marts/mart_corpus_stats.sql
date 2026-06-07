-- Mart: per-document corpus statistics for monitoring / data quality.
select
    source_path,
    count(*)                       as n_chunks,
    sum(chunk_len)                 as total_chars,
    round(avg(chunk_len), 1)       as avg_chunk_len,
    min(ingest_date)               as first_ingested
from {{ ref('stg_gold_chunks') }}
group by source_path
order by n_chunks desc
