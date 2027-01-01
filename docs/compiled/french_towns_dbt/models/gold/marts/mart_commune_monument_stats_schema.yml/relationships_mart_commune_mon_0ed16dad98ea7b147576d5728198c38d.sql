
    
    

with child as (
    select commune_entity_id as from_field
    from "polaris"."lakehouse"."mart_commune_monument_stats"
    where commune_entity_id is not null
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


