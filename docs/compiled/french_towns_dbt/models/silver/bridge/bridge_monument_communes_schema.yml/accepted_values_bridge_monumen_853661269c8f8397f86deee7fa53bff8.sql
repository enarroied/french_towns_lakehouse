
    
    

with all_values as (

    select
        is_primary as value_field,
        count(*) as n_records

    from "polaris"."lakehouse"."bridge_monument_communes"
    group by is_primary

)

select *
from all_values
where value_field not in (
    'True','False'
)


