
    
    

with child as (
    select calendar_id as from_field
    from "polaris"."lakehouse"."fact_classification_history"
    where calendar_id is not null
),

parent as (
    select id as to_field
    from "polaris"."lakehouse"."dim_calendar"
)

select
    from_field

from child
left join parent
    on child.from_field = parent.to_field

where parent.to_field is null


