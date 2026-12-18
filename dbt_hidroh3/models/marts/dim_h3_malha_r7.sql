-- Gold Dimensão: Malha H3 Resolução 7 com áreas reais, hierarquia R6/R5,
-- linha de base estrutural ISH (PNSH) e geometria ordenada por curva de Hilbert.

select
    g.h3_r7,
    g.h3_r7_str,
    g.h3_r6,
    g.h3_r5,
    g.area_km2,
    g.centroid_lat,
    g.centroid_lon,
    i.ish_composto_2035,
    i.ish_humana,
    i.ish_economica,
    i.ish_ecossistemica,
    i.ish_resiliencia,
    i.vuln_ish_norm,
    g.regiao_hidro,
    g.geom
from {{ ref('stg_h3_grid_r7') }} g
left join {{ ref('int_ish_h3_r7') }} i
  on g.h3_r7 = i.h3_r7
order by ST_Hilbert(g.geom)
