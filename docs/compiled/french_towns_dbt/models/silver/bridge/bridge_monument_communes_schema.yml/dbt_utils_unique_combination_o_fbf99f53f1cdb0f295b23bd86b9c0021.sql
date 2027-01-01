





with validation_errors as (

    select
        monument_entity_id, commune_entity_id
    from "polaris"."lakehouse"."bridge_monument_communes"
    group by monument_entity_id, commune_entity_id
    having count(*) > 1

)

select *
from validation_errors


