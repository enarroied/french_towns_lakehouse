
    
    

select
    id as unique_field,
    count(*) as n_records

from "polaris"."lakehouse"."mart_commune_monument_stats"
where id is not null
group by id
having count(*) > 1


