select * from {{ ref('totals') }}
where n <> (select sum(n) from {{ ref('by_type') }})
   or n <> (select sum(n) from {{ ref('by_ward') }})
   or priced <> (select count(*) from {{ ref('points') }})
   or abs(100 - (select sum(share_pct) from {{ ref('by_type') }})) > 0.000001
