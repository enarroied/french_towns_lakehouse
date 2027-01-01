





with validation_errors as (

    select
        commune_entity_id, annee, criminality_indicateur_entity_id
    from "polaris"."lakehouse"."fact_criminality"
    group by commune_entity_id, annee, criminality_indicateur_entity_id
    having count(*) > 1

)

select *
from validation_errors


