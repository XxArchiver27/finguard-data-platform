select tx_id from {{ ref('features') }} group by tx_id
having count(*)<>1 or min(amount_kop)<=0 or tx_id is null
