-- Contrato 2: ausência de sentinelas <= -999 e precipitação negativa na série INMET.

select
    codigo_wmo,
    ano_mes,
    precip_total_mm,
    temp_media_c,
    umid_media_pct
from {{ ref('fct_clima_inmet_estacao_mensal') }}
where precip_total_mm < 0
   or precip_total_mm <= -999
   or temp_media_c <= -999
   or umid_media_pct < 0
   or umid_media_pct > 100
