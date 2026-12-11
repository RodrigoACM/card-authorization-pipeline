-- Hour of day dimension, 0 to 23, with a label and period for reports.
select
    hour::smallint as hour,
    lpad(hour::text, 2, '0') || ':00' as hour_label,
    case
        when hour < 6 then 'Night'
        when hour < 12 then 'Morning'
        when hour < 18 then 'Afternoon'
        else 'Evening'
    end as day_period
from generate_series(0, 23) as hour
