-- Composite-key uniqueness for mart_order_status, same pattern as the other
-- unique_*.sql tests in this directory (see unique_regional_sales.sql for why a
-- singular test, not a dbt_utils macro).
select event_date, order_status, count(*) as n
from {{ ref('mart_order_status') }}
group by 1, 2
having count(*) > 1
