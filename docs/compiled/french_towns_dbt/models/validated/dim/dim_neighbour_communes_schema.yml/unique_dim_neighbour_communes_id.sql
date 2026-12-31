
    
    

select
    id as unique_field,
    count(*) as n_records

from "polaris"."lakehouse"."dim_neighbour_communes"
where id is not null
group by id
having count(*) > 1


