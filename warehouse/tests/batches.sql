with facts as (
 select batch_day,count(*) as n from {{ source('bank','transactions') }} group by batch_day
)
select * from facts full join {{ source('bank','audit') }} using (batch_day)
where n is distinct from accepted
