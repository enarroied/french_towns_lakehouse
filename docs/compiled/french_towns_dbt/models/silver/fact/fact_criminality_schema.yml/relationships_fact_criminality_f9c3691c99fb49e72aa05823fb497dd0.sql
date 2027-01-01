
    
    

with child as (
    select criminality_indicateur_entity_id as from_field
    from "polaris"."lakehouse"."fact_criminality"
    where criminality_indicateur_entity_id is not null
),

parent as (
    select criminality_indicateur_entity_id as to_field
    from "polaris"."lakehouse"."dim_criminality_indicateur"
)

select
    from_field

from child
left join parent
    on child.from_field = parent.to_field

where parent.to_field is null


