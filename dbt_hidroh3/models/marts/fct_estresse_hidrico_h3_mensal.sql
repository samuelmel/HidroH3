-- Gold Fato Principal: Estresse e Competição Hídrica Mensal por Hexágono H3 Res 7
-- Mantém os 4 subíndices auditáveis separados e calcula o composto IECH (0–100)
-- com pesos parametrizados: 35% ICQ Rede + 25% Competição + 25% Clima INMET + 15% Vulnerabilidade ISH.

with clima as (
    select *
    from {{ ref('int_inmet_idw_h3_mensal') }}
),

icq as (
    select *
    from {{ ref('int_icq_rede_h3_mensal') }}
),

comp as (
    select
        h3_r7,
        regiao_hidro,
        sub_competicao
    from {{ ref('fct_competicao_setorial_h3') }}
),

ish as (
    select
        h3_r7,
        vuln_ish_norm
    from {{ ref('int_ish_h3_r7') }}
),

combined as (
    select
        c.h3_r7,
        c.ano,
        c.mes,
        c.ano_mes,
        comp.regiao_hidro,
        coalesce(q.q_demanda_local_m3s, 0.0) as q_demanda_local_m3s,
        coalesce(q.q_demanda_montante_pond_m3s, 0.0) as q_demanda_montante_pond_m3s,
        q.q95_disp_pond_m3s,
        coalesce(q.icq_medio, 0.0) as icq_medio,
        coalesce(q.icq_pior_trecho, 0.0) as icq_pior_trecho,
        coalesce(q.flag_rio_intermitente, false) as flag_rio_intermitente,
        c.precip_idw_mm,
        c.aporte_chuva_m3,
        c.z_precip_1m,
        c.z_precip_3m,
        c.temp_idw_c,
        c.umid_idw_pct,
        c.dist_estacao_inmet_km,
        c.n_estacoes_raio_100km,
        c.flag_baixa_confianca_climatica,
        -- Pilar 1 (ICQ): normalização por faixas regulatórias ANA (ICQ >= 1.0 -> saturação 1.0)
        greatest(0.0, least(1.0, coalesce(q.icq_medio, 0.0))) as sub_icq,
        -- Pilar 2 (Competição Setorial + Pressão Subterrânea)
        coalesce(comp.sub_competicao, 0.0) as sub_competicao,
        -- Pilar 3 (Anomalia Climática INMET): trunca Z em [-3, +3]; seca (Z=-3) -> 1.0, excesso (Z=+3) -> 0.0
        case
            when c.z_precip_3m is not null
            then greatest(0.0, least(1.0, (3.0 - greatest(-3.0, least(3.0, c.z_precip_3m))) / 6.0))
            when c.z_precip_1m is not null
            then greatest(0.0, least(1.0, (3.0 - greatest(-3.0, least(3.0, c.z_precip_1m))) / 6.0))
            else 0.5
        end as sub_clima,
        -- Pilar 4 (Vulnerabilidade Estrutural ISH invertido)
        coalesce(i.vuln_ish_norm, 0.5) as sub_ish
    from clima c
    join comp
      on c.h3_r7 = comp.h3_r7
    left join icq q
      on c.h3_r7 = q.h3_r7
     and c.mes = q.mes
    left join ish i
      on c.h3_r7 = i.h3_r7
)

select
    *,
    round(
        100.0 * (
            0.35 * sub_icq
            + 0.25 * sub_competicao
            + 0.25 * sub_clima
            + 0.15 * sub_ish
        ),
        2
    ) as iech_score_0_100
from combined
order by h3_r7, ano_mes
