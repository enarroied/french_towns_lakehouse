
    
    

select
    id as unique_field,
    count(*) as n_records

from "polaris"."lakehouse"."bridge_source_links"
where id is not null
group by id
having count(*) > 1


