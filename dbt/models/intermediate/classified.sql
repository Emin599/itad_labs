select *,
       concat_ws(',',
        case when listing_id is null or copies <> 1 then 'unique_id' end,
        case when ward is null or ward not in (select ward from {{ ref('wards') }}) then 'ward_known' end,
        case when room_type is null or room_type not in ('Entire home/apt','Private room','Hotel room','Shared room') then 'valid_room' end,
        case when available_days is null or available_days not between 0 and 365 then 'valid_days' end,
        case when price is not null and (price_usd is null or price_usd <= 0) then 'valid_price' end) as quality_rule_ids,
       concat_ws(' | ',
        case when listing_id is null or copies <> 1 then 'Нет ключа или есть дубликат' end,
        case when ward is null or ward not in (select ward from {{ ref('wards') }}) then 'Район отсутствует в справочнике' end,
        case when room_type is null or room_type not in ('Entire home/apt','Private room','Hotel room','Shared room') then 'Неизвестный тип жилья' end,
        case when available_days is null or available_days not between 0 and 365 then 'Недопустимая доступность' end,
        case when price is not null and (price_usd is null or price_usd <= 0) then 'Ошибка цены' end) as quarantine_reason
from {{ ref('normalized') }}
