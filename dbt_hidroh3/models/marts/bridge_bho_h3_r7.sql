-- Gold Ponte Geoespacial BHO 2017 5K <-> H3 Resolução 7 (Chave Primária: cotrecho, h3_r7)

select
    b.cotrecho,
    b.cobacia,
    b.cocursodag,
    b.h3_r7,
    b.area_overlap_km2,
    b.weight_bho_to_h3,
    b.weight_h3_to_bho,
    t.dedominial,
    b.regiao_hidro
from read_parquet('../data/silver/silver_bridge_bho_h3_r7.parquet') b
left join {{ ref('stg_bho_demanda_mensal') }} t
  on b.cotrecho = t.cotrecho
