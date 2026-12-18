-- Interpolação IDW mensal (k=5, p=2) das estações INMET para os centróides H3 Res 7

select
    h3_r7,
    ano,
    mes,
    ano_mes,
    precip_idw_mm,
    aporte_chuva_m3,
    z_precip_1m,
    z_precip_3m,
    temp_idw_c,
    umid_idw_pct,
    dist_estacao_inmet_km,
    n_estacoes_raio_100km,
    flag_baixa_confianca_climatica
from read_parquet('../data/silver/silver_inmet_idw_h3_mensal.parquet')
