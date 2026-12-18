-- Gold Fato Climático por Estação INMET (Chave Primária: codigo_wmo, ano_mes)

select
    codigo_wmo,
    uf,
    regiao,
    estacao,
    lat,
    lon,
    ano,
    mes,
    ano_mes,
    precip_total_mm,
    precip_3m_mm,
    temp_media_c,
    temp_max_c,
    umid_media_pct,
    pct_completude_horas,
    z_precip_1m,
    z_precip_3m,
    z_temp_1m,
    pnp_pct
from {{ ref('stg_inmet_estacao_mensal') }}
