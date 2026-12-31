





with validation_errors as (

    select
        commune_entity_id
    from "memory"."main"."dim_commune_monument_stats"
    group by commune_entity_id
    having count(*) > 1

)

select *
from validation_errors


