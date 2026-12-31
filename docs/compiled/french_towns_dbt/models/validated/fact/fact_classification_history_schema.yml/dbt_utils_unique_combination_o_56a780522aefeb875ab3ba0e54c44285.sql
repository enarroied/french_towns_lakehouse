





with validation_errors as (

    select
        monument_entity_id, event_date, new_protection_level
    from "memory"."main"."fact_classification_history"
    group by monument_entity_id, event_date, new_protection_level
    having count(*) > 1

)

select *
from validation_errors


