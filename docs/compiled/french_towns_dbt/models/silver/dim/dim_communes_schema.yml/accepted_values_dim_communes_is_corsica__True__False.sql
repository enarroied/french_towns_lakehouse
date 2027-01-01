
    
    

with all_values as (

    select
        is_corsica as value_field,
        count(*) as n_records

    from "polaris"."lakehouse"."dim_communes"
    group by is_corsica

)

select *
from all_values
where value_field not in (
    'True','False'
)


