-- Gold Dimension: Calendar date dimension (2026-01-01 to 2027-12-31).
-- Grain: 1 row per calendar day.

with date_spine as (
    select
        cast(d as date) as full_date
    from generate_series(date '2026-01-01', date '2027-12-31', interval 1 day) as t(d)
)

select
    cast(strftime(full_date, '%Y%m%d') as integer) as date_key,
    full_date,
    extract(year from full_date)::integer as year,
    extract(quarter from full_date)::integer as quarter,
    extract(month from full_date)::integer as month,
    strftime(full_date, '%B') as month_name,
    strftime(full_date, '%Y-%m') as year_month,
    extract(week from full_date)::integer as week_of_year,
    extract(isodow from full_date)::integer as day_of_week_num,
    strftime(full_date, '%A') as day_name,
    (extract(isodow from full_date) in (6, 7)) as is_weekend,
    (full_date = date_trunc('month', full_date)::date) as is_month_start,
    (full_date = last_day(full_date)) as is_month_end
from date_spine
order by full_date
