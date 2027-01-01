





with validation_errors as (

    select
        commune_entity_id
    from "polaris"."lakehouse"."mart_commune_monument_stats"
    group by commune_entity_id
    having count(*) > 1

)

select *
from validation_errors


