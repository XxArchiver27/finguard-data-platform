select 1 where
 (select sum(operations) from {{ ref('daily') }}) <> (select count(*) from {{ ref('features') }})
 or (select sum(volume_kop) from {{ ref('daily') }}) <> (select sum(volume_kop) from {{ ref('customer_month') }})
 or exists (select 1 from {{ source('bank','audit') }} where accepted+rejected+duplicate_count<>received)
