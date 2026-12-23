select s.listing_id, w.ward, s.room_type, s.price_usd,
       s.available_days, s.missing_price, 1 as offer_count
from {{ ref('staging') }} s left join {{ ref('wards') }} w on s.ward = w.ward
