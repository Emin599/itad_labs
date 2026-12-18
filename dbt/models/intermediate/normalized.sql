select *,
       try_cast(id as bigint) as listing_id,
       trim(neighbourhood_cleansed) as ward,
       case when regexp_full_match(availability_365, '[0-9]+')
            then try_cast(availability_365 as integer) end as available_days,
       try_cast(replace(replace(price,'$',''),',','') as decimal(12,2)) as price_usd,
       count(*) over (partition by try_cast(id as bigint)) as copies
from {{ source('raw','listings') }}
