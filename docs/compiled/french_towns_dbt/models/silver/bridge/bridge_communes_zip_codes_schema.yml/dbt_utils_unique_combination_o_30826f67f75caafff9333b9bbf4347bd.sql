





with validation_errors as (

    select
        commune_entity_id, zip_code_entity_id
    from "polaris"."lakehouse"."bridge_communes_zip_codes"
    group by commune_entity_id, zip_code_entity_id
    having count(*) > 1

)

select *
from validation_errors


