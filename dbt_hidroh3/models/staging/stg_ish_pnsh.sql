-- ISH (PNSH — BHO 2013) com inversão de polaridade explícita para Vulnerabilidade Estrutural [0, 1]

select
    fid,
    ace_cd,
    ire_cs_ish,
    ire_cs_hum,
    ire_cs_eco,
    ire_cs_amb,
    ire_cs_res,
    ish_bra_gr,
    gr_ish_hum,
    gr_ish_eco,
    gr_ish_amb,
    gr_ish_res,
    -- Inversão explícita de polaridade: ISH=1 -> V=1.0; ISH=5 -> V=0.0
    case
        when ire_cs_ish is not null
        then greatest(0.0, least(1.0, (5.0 - ire_cs_ish) / 4.0))
        else null
    end as vuln_ish_norm,
    regiao_hidro
from read_parquet('../data/bronze/ana/ish_pnsh.parquet')
