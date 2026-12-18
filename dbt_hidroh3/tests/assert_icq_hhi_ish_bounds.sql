-- Contrato 4: integridade de unidades e intervalos dos indicadores Gold
-- (icq_medio >= 0, hhi_setorial in [0, 1], vuln_ish_norm in [0, 1], iech_score_0_100 in [0, 100]).

select 'icq_or_iech' as check_name, cast(h3_r7 as varchar) as key_id
from {{ ref('fct_estresse_hidrico_h3_mensal') }}
where icq_medio < 0
   or icq_pior_trecho < 0
   or iech_score_0_100 < 0
   or iech_score_0_100 > 100

union all

select 'hhi' as check_name, cast(h3_r7 as varchar) as key_id
from {{ ref('fct_competicao_setorial_h3') }}
where hhi_setorial < 0 or hhi_setorial > 1
   or indice_conflito < 0 or indice_conflito > 1

union all

select 'vuln_ish' as check_name, cast(h3_r7 as varchar) as key_id
from {{ ref('dim_h3_malha_r7') }}
where vuln_ish_norm is not null
  and (vuln_ish_norm < 0 or vuln_ish_norm > 1)
