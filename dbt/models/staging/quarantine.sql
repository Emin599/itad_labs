select * exclude (listing_id, ward, available_days, price_usd, copies)
from {{ ref('classified') }} where quality_rule_ids <> ''
