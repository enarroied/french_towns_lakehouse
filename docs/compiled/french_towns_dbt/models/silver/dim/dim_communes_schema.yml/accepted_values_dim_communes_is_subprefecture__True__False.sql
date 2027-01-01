
    
    

with all_values as (

    select
        is_subprefecture as value_field,
        count(*) as n_records

    from "polaris"."lakehouse"."dim_communes"
    group by is_subprefecture

)

select *
from all_values
where value_field not in (
    'True','False'
)


