select listing_id, ward, room_type, price_usd, available_days,
       price is null as missing_price
from {{ ref('classified') }} where quality_rule_ids = ''
