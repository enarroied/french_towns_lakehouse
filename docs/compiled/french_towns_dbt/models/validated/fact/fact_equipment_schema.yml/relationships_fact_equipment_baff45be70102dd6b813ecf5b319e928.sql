
    
    

with child as (
    select equipment_type_id as from_field
    from "memory"."main"."fact_equipment"
    where equipment_type_id is not null
),

parent as (
    select equipment_type_id as to_field
    from "memory"."main"."dim_equipment"
)

select
    from_field

from child
left join parent
    on child.from_field = parent.to_field

where parent.to_field is null


