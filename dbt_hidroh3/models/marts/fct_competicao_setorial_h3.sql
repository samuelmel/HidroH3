-- Gold Fato Competição Setorial e Pressão Subterrânea por Hexágono H3 Res 7
-- Normaliza densidades por h3_cell_area(h3_r7, 'km^2') e calcula HHI setorial + Índice de Conflito (1 - HHI).

with grid as (
    select
        h3_r7,
        area_km2,
        regiao_hidro
    from {{ ref('stg_h3_grid_r7') }}
),

cnarh_eff as (
    select
        h3_r7,
        tipo_manancial,
        macrosetor,
        q_eq_anual_m3s,
        inclui_demanda_efetiva,
        inclui_demanda_em_analise,
        eh_consuntivo,
        eh_captacao,
        profundidade_poco_m
    from {{ ref('stg_cnarh_outorgas') }}
),

agg_hex as (
    select
        h3_r7,
        count(*) filter (where inclui_demanda_efetiva and eh_captacao and tipo_manancial = 'SUPERFICIAL') as n_outorgas_sup,
        count(*) filter (where inclui_demanda_efetiva and eh_captacao and tipo_manancial = 'SUBTERRANEA') as n_outorgas_sub,
        sum(case when inclui_demanda_efetiva and eh_captacao and eh_consuntivo and tipo_manancial = 'SUPERFICIAL' then q_eq_anual_m3s else 0.0 end) as q_superficial_m3s,
        sum(case when inclui_demanda_efetiva and eh_captacao and eh_consuntivo and tipo_manancial = 'SUBTERRANEA' then q_eq_anual_m3s else 0.0 end) as q_subterranea_m3s,
        sum(case when inclui_demanda_efetiva and eh_captacao and eh_consuntivo and macrosetor = 'Irrigação' then q_eq_anual_m3s else 0.0 end) as q_irrigacao_m3s,
        sum(case when inclui_demanda_efetiva and eh_captacao and eh_consuntivo and macrosetor = 'Abastecimento Público / Consumo Humano' then q_eq_anual_m3s else 0.0 end) as q_abastecimento_m3s,
        sum(case when inclui_demanda_efetiva and eh_captacao and eh_consuntivo and macrosetor = 'Indústria' then q_eq_anual_m3s else 0.0 end) as q_industria_m3s,
        sum(case when inclui_demanda_efetiva and eh_captacao and eh_consuntivo and macrosetor = 'Mineração' then q_eq_anual_m3s else 0.0 end) as q_mineracao_m3s,
        sum(case when inclui_demanda_efetiva and eh_captacao and eh_consuntivo and macrosetor = 'Criação Animal / Aquicultura' then q_eq_anual_m3s else 0.0 end) as q_pecuaria_aqui_m3s,
        sum(case when inclui_demanda_efetiva and eh_captacao and eh_consuntivo and macrosetor = 'Outros' then q_eq_anual_m3s else 0.0 end) as q_outros_m3s,
        sum(case when inclui_demanda_em_analise and eh_captacao and eh_consuntivo then q_eq_anual_m3s else 0.0 end) as q_em_analise_m3s,
        avg(profundidade_poco_m) filter (where tipo_manancial = 'SUBTERRANEA') as profundidade_media_pocos_m
    from cnarh_eff
    group by h3_r7
),

scored as (
    select
        g.h3_r7,
        2026::smallint as ano_ref,
        g.regiao_hidro,
        coalesce(a.n_outorgas_sup, 0)::integer as n_outorgas_sup,
        coalesce(a.n_outorgas_sub, 0)::integer as n_outorgas_sub,
        (coalesce(a.n_outorgas_sup, 0) + coalesce(a.n_outorgas_sub, 0)) / nullif(g.area_km2, 0) as outorgas_por_km2,
        coalesce(a.n_outorgas_sub, 0) / nullif(g.area_km2, 0) as pocos_por_km2,
        coalesce(a.q_superficial_m3s, 0.0) as q_superficial_m3s,
        coalesce(a.q_subterranea_m3s, 0.0) as q_subterranea_m3s,
        coalesce(a.q_irrigacao_m3s, 0.0) as q_irrigacao_m3s,
        coalesce(a.q_abastecimento_m3s, 0.0) as q_abastecimento_m3s,
        coalesce(a.q_industria_m3s, 0.0) as q_industria_m3s,
        coalesce(a.q_mineracao_m3s, 0.0) as q_mineracao_m3s,
        coalesce(a.q_pecuaria_aqui_m3s, 0.0) as q_pecuaria_aqui_m3s,
        coalesce(a.q_outros_m3s, 0.0) as q_outros_m3s,
        coalesce(a.q_em_analise_m3s, 0.0) as q_em_analise_m3s,
        a.profundidade_media_pocos_m,
        (
            coalesce(a.q_irrigacao_m3s, 0.0)
            + coalesce(a.q_abastecimento_m3s, 0.0)
            + coalesce(a.q_industria_m3s, 0.0)
            + coalesce(a.q_mineracao_m3s, 0.0)
            + coalesce(a.q_pecuaria_aqui_m3s, 0.0)
            + coalesce(a.q_outros_m3s, 0.0)
        ) as q_total_consuntivo_m3s
    from grid g
    left join agg_hex a
      on g.h3_r7 = a.h3_r7
),

with_hhi as (
    select
        *,
        case
            when q_total_consuntivo_m3s > 0
            then greatest(
                0.0,
                least(
                    1.0,
                    power(q_irrigacao_m3s / q_total_consuntivo_m3s, 2)
                    + power(q_abastecimento_m3s / q_total_consuntivo_m3s, 2)
                    + power(q_industria_m3s / q_total_consuntivo_m3s, 2)
                    + power(q_mineracao_m3s / q_total_consuntivo_m3s, 2)
                    + power(q_pecuaria_aqui_m3s / q_total_consuntivo_m3s, 2)
                    + power(q_outros_m3s / q_total_consuntivo_m3s, 2)
                )
            )
            else 0.0
        end as hhi_setorial
    from scored
)

select
    h3_r7,
    ano_ref,
    regiao_hidro,
    n_outorgas_sup,
    n_outorgas_sub,
    outorgas_por_km2,
    pocos_por_km2,
    q_superficial_m3s,
    q_subterranea_m3s,
    q_irrigacao_m3s,
    q_abastecimento_m3s,
    q_industria_m3s,
    q_mineracao_m3s,
    q_pecuaria_aqui_m3s,
    q_outros_m3s,
    hhi_setorial,
    case when q_total_consuntivo_m3s > 0 then greatest(0.0, least(1.0, 1.0 - hhi_setorial)) else 0.0 end as indice_conflito,
    (q_abastecimento_m3s > 0) as tem_abastecimento_publico,
    (q_abastecimento_m3s > 0 and q_irrigacao_m3s > 0) as flag_conflito_urbano_agro,
    q_em_analise_m3s,
    profundidade_media_pocos_m,
    -- Subíndice normalizado [0, 1] combinando diversidade de conflito + densidade de outorgas/poços
    greatest(
        0.0,
        least(
            1.0,
            0.50 * (case when q_total_consuntivo_m3s > 0 then (1.0 - hhi_setorial) else 0.0 end)
            + 0.30 * least(1.0, ln(1.0 + coalesce(outorgas_por_km2, 0.0)) / ln(11.0))
            + 0.20 * least(1.0, ln(1.0 + coalesce(pocos_por_km2, 0.0)) / ln(6.0))
        )
    ) as sub_competicao
from with_hhi
