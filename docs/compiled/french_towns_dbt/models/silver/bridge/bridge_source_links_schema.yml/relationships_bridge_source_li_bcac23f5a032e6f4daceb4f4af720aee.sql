
    
    

with child as (
    select source_id as from_field
    from "polaris"."lakehouse"."bridge_source_links"
    where source_id is not null
),

parent as (
    select source_id as to_field
    from "polaris"."lakehouse"."dim_source"
)

select
    from_field

from child
left join parent
    on child.from_field = parent.to_field

where parent.to_field is null


