select ward, room_type, sum(offer_count)::bigint as n, count(price_usd) as priced,
       round(median(price_usd::decimal(14,3)), 2) as median_usd, median(available_days) as median_days
from {{ ref('offers') }} group by ward, room_type
