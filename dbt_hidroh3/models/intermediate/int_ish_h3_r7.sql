-- Projeção do ISH (PNSH — BHO 2013) para H3 Res 7 via ponte independente `silver_bridge_ish2013_h3_r7`
-- Usa `weight_h3_to_ish` (variáveis intensivas / índices) e inverte polaridade para Vulnerabilidade [0, 1].

with bridge as (
    select
        ace_cd,
        h3_r7,
        weight_h3_to_ish
    from read_parquet('../data/silver/silver_bridge_ish2013_h3_r7.parquet')
),

ish as (
    select
        ace_cd,
        ire_cs_ish,
        ire_cs_hum,
        ire_cs_eco,
        ire_cs_amb,
        ire_cs_res
    from {{ ref('stg_ish_pnsh') }}
),

weighted as (
    select
        b.h3_r7,
        sum(i.ire_cs_ish * b.weight_h3_to_ish) / nullif(sum(case when i.ire_cs_ish is not null then b.weight_h3_to_ish else 0 end), 0) as ish_composto_2035,
        sum(i.ire_cs_hum * b.weight_h3_to_ish) / nullif(sum(case when i.ire_cs_hum is not null then b.weight_h3_to_ish else 0 end), 0) as ish_humana,
        sum(i.ire_cs_eco * b.weight_h3_to_ish) / nullif(sum(case when i.ire_cs_eco is not null then b.weight_h3_to_ish else 0 end), 0) as ish_economica,
        sum(i.ire_cs_amb * b.weight_h3_to_ish) / nullif(sum(case when i.ire_cs_amb is not null then b.weight_h3_to_ish else 0 end), 0) as ish_ecossistemica,
        sum(i.ire_cs_res * b.weight_h3_to_ish) / nullif(sum(case when i.ire_cs_res is not null then b.weight_h3_to_ish else 0 end), 0) as ish_resiliencia
    from bridge b
    join ish i
      on b.ace_cd = i.ace_cd
    group by b.h3_r7
)

select
    h3_r7,
    ish_composto_2035,
    ish_humana,
    ish_economica,
    ish_ecossistemica,
    ish_resiliencia,
    -- Inversão explícita de polaridade: ISH 1 (Mínimo) -> 1.00; ISH 5 (Máximo) -> 0.00
    case
        when ish_composto_2035 is not null
        then greatest(0.0, least(1.0, (5.0 - ish_composto_2035) / 4.0))
        else null
    end as vuln_ish_norm
from weighted
