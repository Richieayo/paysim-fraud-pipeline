Select transaction_type, dest_account_type, count(*) AS n 
from paysim_staging.stg_paysim__transactions
group by 1,2
order by DESC