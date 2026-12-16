-- One row per city: earthquakes within 10 miles of the city center, from all loaded data.

with cities as (
    select
        city,
        county,
        st_geogpoint(longitude, latitude) as location
    from {{ ref('cities') }}
),

quakes as (
    select *
    from {{ ref('stg_usgs_earthquakes') }}
    where event_type = 'earthquake'      -- the feed also includes quarry blasts and explosions
      and review_status != 'deleted'
)

select
    c.city,
    c.county,
    count(q.earthquake_id)  as quakes_within_10mi,
    max(q.magnitude)        as strongest_magnitude,
    max(q.occurred_at)      most_recent_quake_at
from cities c
left join quakes q
    on st_dwithin(c.location, q.location, 16093.44)   -- 10 miles in meters
group by c.city, c.county