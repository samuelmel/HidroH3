-- Projeção sazonal (mes 1..12) da Demanda Acumulada na rede BHO + Disponibilidade Q95% -> H3 Res 7
-- Aplica weight_bho_to_h3 para variáveis extensivas (demanda local) e weight_h3_to_bho
-- para variáveis intensivas (ICQ médio), preservando também o pior caso (icq_pior_trecho).

with bho_m as (
    {% for m in range(1, 13) %}
    {% set mm = "%02d" | format(m) %}
    select
        cotrecho,
        {{ m }}::tinyint as mes,
        q_local_m{{ mm }} as q_demanda_local_trecho_m3s,
        q_local_m{{ mm }}_montante as q_demanda_montante_trecho_m3s,
        coalesce(q95_m{{ mm }}_m3s, q95_anual_m3s) as q95_trecho_m3s,
        flag_rio_intermitente
    from {{ ref('stg_bho_demanda_mensal') }}
    {% if not loop.last %}union all{% endif %}
    {% endfor %}
),

reach_icq as (
    select
        cotrecho,
        mes,
        q_demanda_local_trecho_m3s,
        q_demanda_montante_trecho_m3s,
        q95_trecho_m3s,
        flag_rio_intermitente,
        case
            when q95_trecho_m3s is not null and q95_trecho_m3s > 0
            then least(
                5.0,  -- teto (capping) para evitar explosão numérica em trechos intermitentes (0,00005 m³/s)
                greatest(0.0, q_demanda_montante_trecho_m3s / q95_trecho_m3s)
            )
            else null
        end as icq_trecho
    from bho_m
),

bridge as (
    select
        cotrecho,
        h3_r7,
        weight_bho_to_h3,
        weight_h3_to_bho
    from read_parquet('../data/silver/silver_bridge_bho_h3_r7.parquet')
)

select
    b.h3_r7,
    r.mes,
    -- Variável extensiva: redistribuição conservativa com weight_bho_to_h3
    sum(r.q_demanda_local_trecho_m3s * b.weight_bho_to_h3) as q_demanda_local_m3s,
    -- Variáveis intensivas: média ponderada pela fração do hexágono (weight_h3_to_bho)
    sum(r.q_demanda_montante_trecho_m3s * b.weight_h3_to_bho)
        / nullif(sum(b.weight_h3_to_bho), 0) as q_demanda_montante_pond_m3s,
    sum(r.q95_trecho_m3s * b.weight_h3_to_bho)
        / nullif(sum(case when r.q95_trecho_m3s is not null then b.weight_h3_to_bho else 0 end), 0)
        as q95_disp_pond_m3s,
    coalesce(
        sum(r.icq_trecho * b.weight_h3_to_bho)
            / nullif(sum(case when r.icq_trecho is not null then b.weight_h3_to_bho else 0 end), 0),
        0.0
    ) as icq_medio,
    coalesce(max(r.icq_trecho), 0.0) as icq_pior_trecho,
    bool_or(r.flag_rio_intermitente) as flag_rio_intermitente
from bridge b
join reach_icq r
  on b.cotrecho = r.cotrecho
group by b.h3_r7, r.mes
