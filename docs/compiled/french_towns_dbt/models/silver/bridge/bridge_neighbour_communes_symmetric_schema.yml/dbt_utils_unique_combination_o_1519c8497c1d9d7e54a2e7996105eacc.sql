





with validation_errors as (

    select
        from_commune_entity_id, to_commune_entity_id
    from "polaris"."lakehouse"."bridge_neighbour_communes_symmetric"
    group by from_commune_entity_id, to_commune_entity_id
    having count(*) > 1

)

select *
from validation_errors


