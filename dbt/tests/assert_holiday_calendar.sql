-- The calendar must hold the agreed holidays and events: ten holidays in 2026, including Good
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

union all

-- Black Friday (the day after the fourth Thursday of November), its weekend,
-- and Cyber Monday, in 2026 and 2027.
select 'expected ' || expected.calendar_event || ' on ' || expected.calendar_date as problem
from (
    values
        ('2026-11-27'::date, 'black_friday'), ('2026-11-28'::date, 'black_friday_saturday'),
        ('2026-11-29'::date, 'black_friday_sunday'), ('2026-11-30'::date, 'cyber_monday'),
        ('2027-11-26'::date, 'black_friday'), ('2027-11-29'::date, 'cyber_monday')
) as expected (calendar_date, calendar_event)
left join {{ ref('calendar_days') }} as calendar
    on calendar.calendar_date = expected.calendar_date
where calendar.calendar_event is distinct from expected.calendar_event
