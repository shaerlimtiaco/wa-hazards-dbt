-- Grain: one row per (city, earthquake) pair where the epicenter is within 10 miles of the city center.

with cities as (
    select city, county, st_geogpoint(longitude, latitude) as location
    from {{ ref('cities') }}
),

quakes as (
    select *
    from {{ ref('stg_usgs_earthquakes') }}
    where event_type = 'earthquake'
      and review_status != 'deleted'
)

select
    concat(c.city, '|', q.earthquake_id)            as city_quake_id,
    c.city,
    c.county,
    q.earthquake_id,
    q.magnitude,
    q.depth_km,
    q.occurred_at,
    date(q.occurred_at)                             as occurred_date,
    round(st_distance(c.location, q.location) / 1609.344, 2) as distance_mi
from cities c
join quakes q
    on st_dwithin(c.location, q.location, 16093.44)