-- Malha H3 Res 7 do recorte ativo (gerada na Fase 2)

select
    h3_r7,
    h3_r7_str,
    h3_r6,
    h3_r5,
    area_km2,
    centroid_lat,
    centroid_lon,
    regiao_hidro,
    geom
from read_parquet('../data/silver/silver_h3_grid_r7.parquet')
