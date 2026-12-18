-- Contrato 3: conservação de massa na ponte BHO <-> H3 (SUM(weight_bho_to_h3) = 1 por microbacia).

with sums as (
    select
        cotrecho,
        sum(weight_bho_to_h3) as w_sum
    from {{ ref('bridge_bho_h3_r7') }}
    group by cotrecho
)
select cotrecho, w_sum
from sums
where abs(w_sum - 1.0) >= 0.001
