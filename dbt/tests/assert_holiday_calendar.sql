-- The calendar must hold the agreed holidays: ten in 2026, including Good
-- Friday on April 3, and Carnival on February 8 and 9, 2027.
with expected (calendar_date) as (
    values ('2026-04-03'::date), ('2027-02-08'::date), ('2027-02-09'::date)
)

select 'missing holiday ' || expected.calendar_date as problem
from expected
left join {{ ref('calendar_days') }} as calendar
    on calendar.calendar_date = expected.calendar_date
where not coalesce(calendar.is_holiday and not calendar.is_business_day, false)

union all

select 'expected 10 holidays in 2026, found ' || count(*)
from {{ ref('calendar_days') }}
where calendar_year = 2026 and is_holiday
having count(*) <> 10
