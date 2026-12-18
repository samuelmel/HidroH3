-- Staging CNARH: unifica outorgas federais superficiais, estaduais superficiais
-- e estaduais subterrâneas com cascata auditável de vazão contínua equivalente (m³/s)
-- e indexação direta H3 Res 7 e Res 6 a partir das coordenadas originais.

with raw_cnarh as (
    select
        objectid,
        int_cd,
        cnarh_camada,
        'SUPERFICIAL' as tipo_manancial,
        tin_ds,
        tfn_ds,
        tpo_ds,
        tsp_ds,
        cast(int_qt_vazaomedia as double) as int_qt_vazaomedia,
        cast(int_qt_volumeanual as double) as int_qt_volumeanual,
        cast(jan_dad_qt_vazaodia as double) as jan_dad_qt_vazaodia,
        cast(jan_dad_qt_horas as double) as jan_dad_qt_horas,
        cast(jan_dad_qt_dia as double) as jan_dad_qt_dia,
        cast(null as double) as asb_nu_profundidadefinal,
        lat_4326,
        lon_4326
    from read_parquet('../data/bronze/cnarh/outorgas_federais_superficiais.parquet')

    union all

    select
        objectid,
        int_cd,
        cnarh_camada,
        'SUPERFICIAL' as tipo_manancial,
        tin_ds,
        tfn_ds,
        tpo_ds,
        tsp_ds,
        cast(int_qt_vazaomedia as double) as int_qt_vazaomedia,
        cast(int_qt_volumeanual as double) as int_qt_volumeanual,
        cast(jan_dad_qt_vazaodia as double) as jan_dad_qt_vazaodia,
        cast(jan_dad_qt_horas as double) as jan_dad_qt_horas,
        cast(jan_dad_qt_dia as double) as jan_dad_qt_dia,
        cast(null as double) as asb_nu_profundidadefinal,
        lat_4326,
        lon_4326
    from read_parquet('../data/bronze/cnarh/outorgas_estaduais_superficiais.parquet')

    union all

    select
        objectid,
        int_cd,
        cnarh_camada,
        'SUBTERRANEA' as tipo_manancial,
        tin_ds,
        tfn_ds,
        tpo_ds,
        tsp_ds,
        cast(int_qt_vazaomedia as double) as int_qt_vazaomedia,
        cast(int_qt_volumeanual as double) as int_qt_volumeanual,
        cast(null as double) as jan_dad_qt_vazaodia,
        cast(null as double) as jan_dad_qt_horas,
        cast(null as double) as jan_dad_qt_dia,
        cast(asb_nu_profundidadefinal as double) as asb_nu_profundidadefinal,
        lat_4326,
        lon_4326
    from read_parquet('../data/bronze/cnarh/outorgas_estaduais_subterraneas.parquet')
),

joined as (
    select
        r.*,
        coalesce(s.inclui_demanda_efetiva, false) as inclui_demanda_efetiva,
        coalesce(s.inclui_demanda_em_analise, false) as inclui_demanda_em_analise,
        coalesce(f.macrosetor, 'Outros') as macrosetor,
        coalesce(f.eh_consuntivo, true) as eh_consuntivo,
        case
            when r.tin_ds in ('Captação', 'Captação em Barramento de Regularização')
            then true else false
        end as eh_captacao
    from raw_cnarh r
    left join {{ ref('seed_cnarh_situacao') }} s
      on r.tsp_ds = s.tsp_ds_canonico
    left join {{ ref('seed_cnarh_finalidade_setor') }} f
      on r.tfn_ds = f.tfn_ds_padrao
)

select
    objectid,
    int_cd,
    cnarh_camada,
    tipo_manancial,
    tin_ds,
    tfn_ds,
    tpo_ds,
    tsp_ds,
    macrosetor,
    eh_consuntivo,
    eh_captacao,
    inclui_demanda_efetiva,
    inclui_demanda_em_analise,
    lat_4326,
    lon_4326,
    -- Reindexação direta das coordenadas originais (evita desvio de 6,5% do h3_cell_to_parent)
    h3_latlng_to_cell(lat_4326, lon_4326, 7) as h3_r7,
    h3_latlng_to_cell(lat_4326, lon_4326, 6) as h3_r6,
    -- Cascata auditável de vazão contínua equivalente (m³/s)
    case
        when jan_dad_qt_vazaodia is not null and jan_dad_qt_vazaodia > 0
         and jan_dad_qt_horas is not null and jan_dad_qt_horas > 0
         and jan_dad_qt_dia is not null and jan_dad_qt_dia > 0
        then (
            jan_dad_qt_vazaodia
            * least(jan_dad_qt_horas, 24.0)
            * least(jan_dad_qt_dia, 31.0)
        ) / (31.0 * 86400.0)
        when int_qt_volumeanual is not null and int_qt_volumeanual > 0
        then int_qt_volumeanual / (365.0 * 86400.0)
        when int_qt_vazaomedia is not null and int_qt_vazaomedia > 0
        then int_qt_vazaomedia / 3600.0
        else 0.0
    end as q_eq_anual_m3s,
    case
        when jan_dad_qt_vazaodia is not null and jan_dad_qt_vazaodia > 0
         and jan_dad_qt_horas is not null and jan_dad_qt_horas > 0
         and jan_dad_qt_dia is not null and jan_dad_qt_dia > 0
        then 'mensal_regime'
        when int_qt_volumeanual is not null and int_qt_volumeanual > 0
        then 'volume_anual'
        when int_qt_vazaomedia is not null and int_qt_vazaomedia > 0
        then 'vazao_media_bruta'
        else 'sem_vazao'
    end as metodo_estimativa_vazao,
    case
        when asb_nu_profundidadefinal > 0 and asb_nu_profundidadefinal < 3000
        then asb_nu_profundidadefinal
        else null
    end as profundidade_poco_m
from joined
where lat_4326 is not null
  and lon_4326 is not null
