select listing_id from {{ ref('offers') }}
where available_days is null or available_days not between 0 and 365
   or price_usd <= 0 or missing_price is distinct from (price_usd is null)
   or offer_count is distinct from 1
