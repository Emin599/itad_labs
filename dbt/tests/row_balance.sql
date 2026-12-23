select 1 as wrong_balance
where (select count(*) from {{ source('raw','listings') }})
   <> (select count(*) from {{ ref('staging') }}) + (select count(*) from {{ ref('quarantine') }})
   or (select count(*) from {{ ref('offers') }}) <> (select count(*) from {{ ref('staging') }})
