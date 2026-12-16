-- Fails if any row in the fact table is farther than 10 miles from its city.
select *
from {{ ref('fct_city_earthquakes') }}
where distance_mi > 10.0