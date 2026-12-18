select listing_id, room_type, price_usd, available_days from {{ ref('offers') }} where not missing_price
