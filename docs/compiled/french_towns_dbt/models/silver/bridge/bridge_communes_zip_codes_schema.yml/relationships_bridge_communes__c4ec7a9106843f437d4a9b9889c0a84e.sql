
    
    

with child as (
    select zip_code_entity_id as from_field
    from "polaris"."lakehouse"."bridge_communes_zip_codes"
    where zip_code_entity_id is not null
),

parent as (
    select zip_code_entity_id as to_field
    from "polaris"."lakehouse"."dim_zip_codes"
)

select
    from_field

from child
left join parent
    on child.from_field = parent.to_field

where parent.to_field is null


