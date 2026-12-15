-- The report theme follows the retail event windows: 7 days before each event
-- through the event day (Black Friday through its Sunday, Cyber Monday alone).
-- Checked on 2026 dates; returns the days whose theme differs.
with expected (calendar_date, seasonal_theme) as (
    values
        ('2026-02-06'::date, 'normal'),
        ('2026-02-07'::date, 'valentinesday'),
        ('2026-02-14'::date, 'valentinesday'),
        ('2026-02-15'::date, 'normal'),
        ('2026-03-28'::date, 'normal'),
        ('2026-03-29'::date, 'easter'),
        ('2026-04-05'::date, 'easter'),
        ('2026-05-02'::date, 'normal'),
        ('2026-05-03'::date, 'mothersday'),
        ('2026-05-10'::date, 'mothersday'),
        ('2026-11-19'::date, 'normal'),
        ('2026-11-20'::date, 'blackfriday'),
        ('2026-11-29'::date, 'blackfriday'),
        ('2026-11-30'::date, 'cybermonday'),
        ('2026-12-01'::date, 'normal'),
        ('2026-12-18'::date, 'christmas'),
        ('2026-12-25'::date, 'christmas'),
        ('2026-12-26'::date, 'normal')
)

select expected.calendar_date, expected.seasonal_theme as expected_theme, days.seasonal_theme
from expected
join {{ ref('calendar_days') }} as days
    on days.calendar_date = expected.calendar_date
where days.seasonal_theme <> expected.seasonal_theme
