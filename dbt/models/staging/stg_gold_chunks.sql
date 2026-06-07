-- Staging: read Gold parquet directly via DuckDB, light typing/renaming.
with source as (
    select * from read_parquet('../data/gold/**/*.parquet')
)
select
    chunk_id,
    source_path,
    cast(chunk_seq as integer) as chunk_seq,
    chunk,
    cast(chunk_len as integer) as chunk_len,
    cast(ingest_date as date)  as ingest_date
from source
