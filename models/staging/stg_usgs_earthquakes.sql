-- One row per earthquake: the newest copy of each, parsed from raw JSON into typed columns.

with source as (
    select * from {{ source('raw', 'usgs_earthquakes') }}
),

latest_copy as (
    -- The raw table holds one copy per load. Keep only the most recent.
    select *
    from source
    where true
    qualify row_number() over (partition by feature_id order by loaded_at desc) = 1
),

parsed as (
    select
        feature_id                                                              as earthquake_id,
        safe_cast(json_value(feature_json, '$.properties.mag') as float64)     as magnitude,
        json_value(feature_json, '$.properties.place')                          as place,
        timestamp_millis(cast(json_value(feature_json, '$.properties.time') as int64))    as occurred_at,
        timestamp_millis(cast(json_value(feature_json, '$.properties.updated') as int64)) as usgs_updated_at,
        safe_cast(json_value(feature_json, '$.geometry.coordinates[0]') as float64) as longitude,
        safe_cast(json_value(feature_json, '$.geometry.coordinates[1]') as float64) as latitude,
        safe_cast(json_value(feature_json, '$.geometry.coordinates[2]') as float64) as depth_km,
        json_value(feature_json, '$.properties.type')                           as event_type,
        json_value(feature_json, '$.properties.status')                         as review_status,
        loaded_at
    from latest_copy
)

select
    *,
    st_geogpoint(longitude, latitude) as location
from parsed