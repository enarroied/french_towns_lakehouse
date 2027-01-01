





with validation_errors as (

    select
        neighbour_entity_id, valid_from
    from "polaris"."lakehouse"."bridge_neighbour_communes"
    group by neighbour_entity_id, valid_from
    having count(*) > 1

)

select *
from validation_errors


