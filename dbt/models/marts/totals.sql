select sum(offer_count)::bigint as n, count(price_usd) as priced,
       median(price_usd) as median_usd, median(available_days) as median_days from {{ ref('offers') }}
