
    
    

with child as (
    select primary_commune_code as from_field
    from "polaris"."lakehouse"."dim_monument"
    where primary_commune_code is not null
),

parent as (
    select commune_entity_id as to_field
    from "polaris"."lakehouse"."dim_communes"
)

select
    from_field

from child
left join parent
    on child.from_field = parent.to_field

where parent.to_field is null


