-- Contrato 1: todas as coordenadas de outorgas CNARH e estações INMET
-- devem situar-se na caixa envolvente do Brasil (lat [-34, 5.5], lon [-74.5, -32]).

select 'cnarh' as origem, lat_4326 as lat, lon_4326 as lon
from {{ ref('stg_cnarh_outorgas') }}
where lat_4326 < -34.0 or lat_4326 > 5.5
   or lon_4326 < -74.5 or lon_4326 > -32.0

union all

select 'inmet' as origem, lat, lon
from {{ ref('fct_clima_inmet_estacao_mensal') }}
where lat < -34.0 or lat > 5.5
   or lon < -74.5 or lon > -32.0
