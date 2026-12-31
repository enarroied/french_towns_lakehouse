





with validation_errors as (

    select
        commune_entity_id, year, equipment_type_id
    from "memory"."main"."fact_equipment"
    group by commune_entity_id, year, equipment_type_id
    having count(*) > 1

)

select *
from validation_errors


