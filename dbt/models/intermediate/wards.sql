select trim(neighbourhood) as ward from {{ source('raw','neighbourhoods') }} where nullif(trim(neighbourhood),'') is not null
