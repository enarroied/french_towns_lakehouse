





with validation_errors as (

    select
        commune_entity_id, year
    from "polaris"."lakehouse"."mart_population_evolution"
    group by commune_entity_id, year
    having count(*) > 1

)

select *
from validation_errors


