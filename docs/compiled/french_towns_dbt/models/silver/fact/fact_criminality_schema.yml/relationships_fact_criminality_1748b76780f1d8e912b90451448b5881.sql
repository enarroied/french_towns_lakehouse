
    
    

with child as (
    select criminality_indicator_id as from_field
    from "polaris"."lakehouse"."fact_criminality"
    where criminality_indicator_id is not null
),

parent as (
    select id as to_field
    from "polaris"."lakehouse"."dim_criminality_indicator"
)

select
    from_field

from child
left join parent
    on child.from_field = parent.to_field

where parent.to_field is null


