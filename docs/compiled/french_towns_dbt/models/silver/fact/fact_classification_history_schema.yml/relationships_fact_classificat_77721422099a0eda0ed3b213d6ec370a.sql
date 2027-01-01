
    
    

with child as (
    select monument_entity_id as from_field
    from "polaris"."lakehouse"."fact_classification_history"
    where monument_entity_id is not null
),

parent as (
    select monument_entity_id as to_field
    from "polaris"."lakehouse"."dim_monument"
)

select
    from_field

from child
left join parent
    on child.from_field = parent.to_field

where parent.to_field is null


