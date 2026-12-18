select room_type, sum(offer_count)::bigint as n, count(price_usd) as priced,
       round(median(price_usd::decimal(14,3)), 2) as median_usd, median(available_days) as median_days,
       100.0 * sum(offer_count) / nullif(sum(sum(offer_count)) over (),0) as share_pct
from {{ ref('offers') }} group by room_type
