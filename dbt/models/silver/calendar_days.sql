-- One row per calendar day, with the holiday and comparison profile used by
-- quality checks and reporting. Sundays and holidays form one comparison group.
-- Calendar events (Christmas Eve, the Saturday before Mother's Day, Black
-- Friday, its weekend, and Cyber Monday) keep their weekday group and are
-- projected from the same event a year earlier.
-- seasonal_theme picks the report banner and color scheme: each retail event
-- shows its theme from 7 days before the event through the event day (Black
-- Friday through its Sunday, Cyber Monday on its own day), otherwise 'normal'.
with days as (
    select generated::date as calendar_date
    from generate_series(
        '{{ var("calendar_start") }}'::date,
        '{{ var("calendar_end") }}'::date,
        interval '1 day'
    ) as generated
),

mothers_day_saturdays as (
    -- The day before the second Sunday of May.
    select make_date(year, 5, 1)
        + ((7 - extract(isodow from make_date(year, 5, 1))::int) % 7 + 7)
        - 1 as calendar_date
    from generate_series(
        extract(year from '{{ var("calendar_start") }}'::date)::int,
        extract(year from '{{ var("calendar_end") }}'::date)::int
    ) as year
),

easter_sundays as (
    -- Anonymous Gregorian algorithm (Meeus/Jones/Butcher).
    select make_date(year, (h + l - 7 * m + 114) / 31, (h + l - 7 * m + 114) % 31 + 1) as calendar_date
    from (
        select year, h, l, (a + 11 * h + 22 * l) / 451 as m
        from (
            select year, a, h, (32 + 2 * e + 2 * i - h - k) % 7 as l
            from (
                select year, a, e, i, k, (19 * a + b - d - g + 15) % 30 as h
                from (
                    select year, year % 19 as a, year / 100 as b, year % 100 % 4 as k,
                        year / 100 / 4 as d, year / 100 % 4 as e, year % 100 / 4 as i,
                        (year / 100 - (year / 100 + 8) / 25 + 1) / 3 as g
                    from generate_series(
                        extract(year from '{{ var("calendar_start") }}'::date)::int,
                        extract(year from '{{ var("calendar_end") }}'::date)::int
                    ) as year
                ) as step1
            ) as step2
        ) as step3
    ) as step4
),

black_fridays as (
    -- The day after the fourth Thursday of November.
    select make_date(year, 11, 1)
        + ((4 - extract(isodow from make_date(year, 11, 1))::int + 7) % 7 + 22) as calendar_date
    from generate_series(
        extract(year from '{{ var("calendar_start") }}'::date)::int,
        extract(year from '{{ var("calendar_end") }}'::date)::int
    ) as year
)

select
    days.calendar_date,
    extract(year from days.calendar_date)::smallint as calendar_year,
    extract(month from days.calendar_date)::smallint as calendar_month,
    extract(isodow from days.calendar_date)::smallint as iso_weekday,
    trim(to_char(days.calendar_date, 'Day')) as weekday_name,
    holidays.holiday_date is not null as is_holiday,
    holidays.holiday_name,
    extract(isodow from days.calendar_date) between 1 and 5
        and holidays.holiday_date is null as is_business_day,
    case
        when holidays.holiday_date is not null or extract(isodow from days.calendar_date) = 7
            then 'sunday_or_holiday'
        else lower(trim(to_char(days.calendar_date, 'Day')))
    end as comparison_group,
    case
        when extract(month from days.calendar_date) = 12 and extract(day from days.calendar_date) = 24
            then 'christmas_eve'
        when mothers_day_saturdays.calendar_date is not null
            then 'mothers_day_saturday'
        when days.calendar_date = black_fridays.calendar_date then 'black_friday'
        when days.calendar_date = black_fridays.calendar_date + 1 then 'black_friday_saturday'
        when days.calendar_date = black_fridays.calendar_date + 2 then 'black_friday_sunday'
        when days.calendar_date = black_fridays.calendar_date + 3 then 'cyber_monday'
    end as calendar_event,
    case
        when days.calendar_date between make_date(extract(year from days.calendar_date)::int, 12, 18)
            and make_date(extract(year from days.calendar_date)::int, 12, 25) then 'christmas'
        when days.calendar_date between black_fridays.calendar_date - 7
            and black_fridays.calendar_date + 2 then 'blackfriday'
        when days.calendar_date = black_fridays.calendar_date + 3 then 'cybermonday'
        when days.calendar_date between mothers_days.calendar_date - 7
            and mothers_days.calendar_date then 'mothersday'
        when days.calendar_date between easter_sundays.calendar_date - 7
            and easter_sundays.calendar_date then 'easter'
        when days.calendar_date between make_date(extract(year from days.calendar_date)::int, 2, 7)
            and make_date(extract(year from days.calendar_date)::int, 2, 14) then 'valentinesday'
        else 'normal'
    end as seasonal_theme
from days
left join {{ ref('holidays') }} as holidays
    on holidays.holiday_date = days.calendar_date
left join mothers_day_saturdays
    on mothers_day_saturdays.calendar_date = days.calendar_date
left join black_fridays
    on extract(year from black_fridays.calendar_date) = extract(year from days.calendar_date)
left join mothers_day_saturdays as mothers_days_eve
    on extract(year from mothers_days_eve.calendar_date) = extract(year from days.calendar_date)
left join lateral (select mothers_days_eve.calendar_date + 1 as calendar_date) as mothers_days on true
left join easter_sundays
    on extract(year from easter_sundays.calendar_date) = extract(year from days.calendar_date)
