
    
    

select
    date_id as unique_field,
    count(*) as n_records

from "polaris"."lakehouse"."dim_calendar"
where date_id is not null
group by date_id
having count(*) > 1


