-- One row per calendar day. Lets metrics show days with zero earthquakes.
select date_day
from unnest(generate_date_array('2026-01-01', '2027-12-31')) as date_day