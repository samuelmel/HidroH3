"""Gera painel geoespacial interativo (HTML autônomo em tela cheia) sobre os GeoParquets Gold."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from hidroh3.config import connect_duckdb, ensure_lakehouse_dirs


def _query_dashboard_payload() -> dict[str, Any]:
    """Extrai KPIs, série temporal mensal, setores, hotspots e GeoJSON Res 6 da camada Gold."""
    dirs = ensure_lakehouse_dirs()
    gold = dirs["gold"]

    p_r6 = (gold / "gold_estresse_hidrico_h3_r6_12m.parquet").as_posix()
    p_r7 = (gold / "gold_estresse_hidrico_h3_r7_12m.parquet").as_posix()
    p_comp = (gold / "gold_competicao_setorial_h3_r7.parquet").as_posix()
    p_fct = (gold / "fct_estresse_hidrico_h3_mensal.parquet").as_posix()
    p_dim = (gold / "dim_h3_malha_r7.parquet").as_posix()

    con = connect_duckdb(":memory:", load_extensions=True)
    try:
        kpi_row = con.execute(
            f"""
            SELECT
                COUNT(*) AS n_hex_r7,
                ROUND(AVG(iech_score_medio_0_100), 2) AS iech_medio,
                ROUND(MAX(iech_score_pico_0_100), 2) AS iech_pico,
                COUNT(*) FILTER (WHERE iech_score_medio_0_100 >= 50) AS hex_alto_estresse,
                ROUND(AVG(dist_estacao_inmet_km), 1) AS dist_media_inmet_km
            FROM read_parquet('{p_r7}')
            """
        ).fetchone()

        comp_row = con.execute(
            f"""
            SELECT
                SUM(n_outorgas_sup) AS n_sup,
                SUM(n_outorgas_sub) AS n_sub,
                ROUND(SUM(q_irrigacao_m3s), 2) AS q_irrig,
                ROUND(SUM(q_abastecimento_m3s), 2) AS q_abast,
                ROUND(SUM(q_industria_m3s), 2) AS q_ind,
                ROUND(SUM(q_mineracao_m3s), 2) AS q_min,
                ROUND(SUM(q_pecuaria_aqui_m3s), 2) AS q_pec,
                ROUND(SUM(q_outros_m3s), 2) AS q_out,
                COUNT(*) FILTER (WHERE flag_conflito_urbano_agro) AS hex_conflito_urb_agro
            FROM read_parquet('{p_comp}')
            """
        ).fetchone()

        ts_rows = con.execute(
            f"""
            SELECT
                ano_mes,
                ROUND(AVG(iech_score_0_100), 2) AS iech_medio,
                ROUND(AVG(z_precip_3m), 3) AS z3m_medio,
                ROUND(AVG(precip_idw_mm), 1) AS precip_media_mm
            FROM read_parquet('{p_fct}')
            GROUP BY ano_mes
            ORDER BY ano_mes
            """
        ).fetchall()

        hotspots = []
        for slug, label, desc, center_lat, center_lon, zoom, lat_lo, lat_hi, lon_lo, lon_hi in (
            (
                "urucuia",
                "Oeste Baiano (Aquífero Urucuia)",
                "Fronteira irrigada com 3,3× mais poços subterrâneos que captações superficiais.",
                -12.5,
                -45.35,
                8,
                -13.5,
                -11.5,
                -46.2,
                -44.5,
            ),
            (
                "verde_grande",
                "Norte de Minas (Verde Grande)",
                "Semiárido mineiro com maior pico de estresse da bacia (IECH 78,1) e forte uso de poços.",
                -15.8,
                -43.35,
                8,
                -16.8,
                -14.8,
                -44.2,
                -42.5,
            ),
            (
                "submedio",
                "Submédio (Petrolina / Juazeiro)",
                "Polo de fruticultura irrigada com maior densidade de outorgas superficiais.",
                -9.4,
                -40.5,
                9,
                -10.0,
                -8.8,
                -41.2,
                -39.8,
            ),
        ):
            hr = con.execute(
                f"""
                SELECT
                    COUNT(*) AS n_hex,
                    SUM(c.n_outorgas_sup) AS n_sup,
                    SUM(c.n_outorgas_sub) AS n_sub,
                    ROUND(SUM(c.q_irrigacao_m3s), 2) AS q_irrig,
                    ROUND(AVG(e.iech_score_medio_0_100), 2) AS iech_medio,
                    ROUND(MAX(e.iech_score_pico_0_100), 2) AS iech_pico
                FROM read_parquet('{p_comp}') c
                JOIN read_parquet('{p_r7}') e ON c.h3_r7 = e.h3_r7
                JOIN read_parquet('{p_dim}') d ON c.h3_r7 = d.h3_r7
                WHERE d.centroid_lat BETWEEN ? AND ?
                  AND d.centroid_lon BETWEEN ? AND ?
                """,
                [lat_lo, lat_hi, lon_lo, lon_hi],
            ).fetchone()
            hotspots.append(
                {
                    "slug": slug,
                    "nome": label,
                    "desc": desc,
                    "lat": center_lat,
                    "lon": center_lon,
                    "zoom": zoom,
                    "n_hex": int(hr[0] or 0),
                    "n_sup": int(hr[1] or 0),
                    "n_sub": int(hr[2] or 0),
                    "q_irrig_m3s": float(hr[3] or 0.0),
                    "iech_medio": float(hr[4] or 0.0),
                    "iech_pico": float(hr[5] or 0.0),
                }
            )

        r6_rows = con.execute(
            f"""
            SELECT
                h3_r6_str,
                ROUND(iech_score_medio_0_100, 1) AS iech,
                ROUND(icq_medio, 3) AS icq,
                ROUND(z_precip_3m_medio, 2) AS z3m,
                ST_AsGeoJSON(geom) AS gj
            FROM read_parquet('{p_r6}')
            """
        ).fetchall()
    finally:
        con.close()

    features = [
        {
            "type": "Feature",
            "properties": {
                "h3": r[0],
                "iech": float(r[1] or 0.0),
                "icq": float(r[2] or 0.0),
                "z3m": float(r[3] or 0.0),
            },
            "geometry": json.loads(r[4]),
        }
        for r in r6_rows
    ]

    return {
        "kpis": {
            "n_hex_r7": int(kpi_row[0]),
            "iech_medio": float(kpi_row[1] or 0.0),
            "iech_pico": float(kpi_row[2] or 0.0),
            "hex_alto_estresse": int(kpi_row[3] or 0),
            "dist_media_inmet_km": float(kpi_row[4] or 0.0),
            "n_outorgas_sup": int(comp_row[0] or 0),
            "n_outorgas_sub": int(comp_row[1] or 0),
            "hex_conflito_urb_agro": int(comp_row[8] or 0),
        },
        "setores_m3s": {
            "Irrigação": float(comp_row[2] or 0.0),
            "Outros": float(comp_row[7] or 0.0),
            "Abastecimento": float(comp_row[3] or 0.0),
            "Indústria": float(comp_row[4] or 0.0),
            "Pecuária/Aquic.": float(comp_row[6] or 0.0),
            "Mineração": float(comp_row[5] or 0.0),
        },
        "timeseries": [
            {
                "ano_mes": r[0],
                "iech": float(r[1] or 0.0),
                "z3m": float(r[2] or 0.0),
                "precip_mm": float(r[3] or 0.0),
            }
            for r in ts_rows
        ],
        "hotspots": hotspots,
        "geojson_r6": {"type": "FeatureCollection", "features": features},
    }


def build_dashboard_html(output_path: Path | None = None) -> Path:
    """Gera o painel HTML escuro em grafite neutro (3 colunas tela cheia) na camada Gold."""
    dirs = ensure_lakehouse_dirs()
    out = output_path or (dirs["gold"] / "hidroh3_sao_francisco_dashboard.html")
    out.parent.mkdir(parents=True, exist_ok=True)

    payload = _query_dashboard_payload()
    k = payload["kpis"]

    def _fmt_int(v: int) -> str:
        return f"{v:,}".replace(",", ".")

    hotspot_buttons_html = "\n".join(
        f"""
        <button class="hotspot-item" onclick="flyToHotspot({h['lat']}, {h['lon']}, {h['zoom']}, '{h['slug']}')" id="hs-{h['slug']}">
          <div class="hs-row">
            <span class="hs-name">{h['nome']}</span>
            <span class="hs-peak">Pico {h['iech_pico']:.1f}</span>
          </div>
          <p class="hs-desc">{h['desc']}</p>
          <div class="hs-stats">
            <span>Sup. <b>{_fmt_int(h['n_sup'])}</b></span>
            <span>Poços <b>{_fmt_int(h['n_sub'])}</b></span>
            <span>Irrig. <b>{h['q_irrig_m3s']:.1f} m³/s</b></span>
          </div>
        </button>
        """
        for h in payload["hotspots"]
    )

    html = f"""<!DOCTYPE html>
<html lang="pt-BR">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>HidroH3 — Estresse e Competição Hídrica (São Francisco)</title>
  <link rel="preconnect" href="https://fonts.googleapis.com">
  <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
  <link href="https://fonts.googleapis.com/css2?family=IBM+Plex+Mono:wght@400;500&family=Plus+Jakarta+Sans:wght@400;500;600;700&display=swap" rel="stylesheet">
  <link rel="stylesheet" href="https://unpkg.com/leaflet@1.9.4/dist/leaflet.css" />
  <script src="https://unpkg.com/leaflet@1.9.4/dist/leaflet.js"></script>
  <script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.4/dist/chart.umd.min.js"></script>
  <style>
    :root,
    [data-theme="dark"] {{
      --basalt: #141517;
      --surface: #1b1d20;
      --elevated: #23262a;
      --hairline: rgba(255, 255, 255, 0.08);
      --hairline-strong: rgba(255, 255, 255, 0.16);
      --ink-1: #eceef0;
      --ink-2: #a9afb8;
      --ink-3: #767d87;
      --ochre: #d98a3c;
      --teal: #3d9a8b;
      --crimson: #d05353;
      --map-bg: #1e2022;
      --legend-bg: rgba(20, 21, 23, 0.92);
    }}
    [data-theme="light"] {{
      --basalt: #f4f5f7;
      --surface: #ffffff;
      --elevated: #eef0f3;
      --hairline: rgba(15, 23, 42, 0.09);
      --hairline-strong: rgba(15, 23, 42, 0.18);
      --ink-1: #141517;
      --ink-2: #4b525c;
      --ink-3: #6c737d;
      --ochre: #c26d1f;
      --teal: #0f766e;
      --crimson: #b91c1c;
      --map-bg: #e5e7eb;
      --legend-bg: rgba(255, 255, 255, 0.94);
    }}
    * {{ box-sizing: border-box; margin: 0; padding: 0; }}
    body {{
      font-family: "Plus Jakarta Sans", -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif;
      background: var(--basalt);
      color: var(--ink-1);
      width: 100vw;
      height: 100vh;
      overflow: hidden;
      display: flex;
      flex-direction: column;
      font-variant-numeric: tabular-nums;
      -webkit-font-smoothing: antialiased;
    }}
    header {{
      width: 100%;
      padding: 12px 20px;
      background: var(--surface);
      border-bottom: 1px solid var(--hairline);
      display: flex;
      justify-content: space-between;
      align-items: baseline;
      gap: 16px;
      flex-shrink: 0;
    }}
    header h1 {{
      font-size: 1.05rem;
      font-weight: 700;
      letter-spacing: -0.02em;
      color: var(--ink-1);
    }}
    header .sub {{
      font-size: 0.78rem;
      color: var(--ink-3);
      margin-left: 10px;
      font-weight: 400;
    }}
    .header-meta {{
      display: flex;
      gap: 16px;
      align-items: center;
      font-size: 0.76rem;
      color: var(--ink-2);
    }}
    .header-meta b {{
      font-family: "IBM Plex Mono", monospace;
      font-weight: 500;
      color: var(--ink-1);
    }}
    .theme-toggle {{
      background: var(--elevated);
      border: 1px solid var(--hairline-strong);
      color: var(--ink-1);
      padding: 5px 11px;
      border-radius: 6px;
      font-family: inherit;
      font-size: 0.74rem;
      font-weight: 600;
      cursor: pointer;
    }}
    .theme-toggle:hover {{ border-color: var(--ochre); }}

    .observatory {{
      flex: 1;
      width: 100%;
      display: grid;
      grid-template-columns: 312px 1fr 404px;
      min-height: 0;
    }}
    .rail {{
      background: var(--surface);
      overflow-y: auto;
      padding: 16px;
      display: flex;
      flex-direction: column;
      gap: 18px;
    }}
    .rail-left {{ border-right: 1px solid var(--hairline); }}
    .rail-right {{ border-left: 1px solid var(--hairline); }}

    .group-heading {{
      font-size: 0.8rem;
      font-weight: 600;
      color: var(--ink-1);
      margin-bottom: 8px;
    }}
    .group-sub {{
      font-size: 0.73rem;
      color: var(--ink-3);
      margin-top: -4px;
      margin-bottom: 10px;
      line-height: 1.4;
    }}

    /* Seletor de camadas */
    .metric-list {{ display: flex; flex-direction: column; gap: 6px; }}
    .metric-btn {{
      width: 100%;
      text-align: left;
      background: transparent;
      border: 1px solid var(--hairline);
      border-radius: 6px;
      padding: 10px 12px;
      color: var(--ink-1);
      cursor: pointer;
    }}
    .metric-btn:hover {{ background: var(--elevated); border-color: var(--hairline-strong); }}
    .metric-btn.active {{
      background: var(--elevated);
      border-color: var(--ochre);
      box-shadow: inset 3px 0 0 var(--ochre);
    }}
    .m-head {{
      display: flex;
      justify-content: space-between;
      align-items: baseline;
      gap: 8px;
    }}
    .m-title {{ font-size: 0.84rem; font-weight: 600; }}
    .m-unit {{
      font-family: "IBM Plex Mono", monospace;
      font-size: 0.7rem;
      color: var(--ochre);
    }}
    .m-desc {{
      font-size: 0.74rem;
      color: var(--ink-2);
      margin-top: 4px;
      line-height: 1.42;
    }}

    /* Inspetor de hexágono */
    .inspector {{
      background: var(--basalt);
      border: 1px solid var(--hairline);
      border-radius: 6px;
      padding: 12px;
    }}
    .insp-code {{
      font-family: "IBM Plex Mono", monospace;
      font-size: 0.74rem;
      color: var(--ink-2);
    }}
    .insp-row {{
      display: grid;
      grid-template-columns: repeat(3, 1fr);
      gap: 8px;
      margin-top: 10px;
      padding-top: 10px;
      border-top: 1px solid var(--hairline);
    }}
    .insp-k {{ font-size: 0.7rem; color: var(--ink-3); }}
    .insp-v {{
      font-family: "IBM Plex Mono", monospace;
      font-size: 0.96rem;
      font-weight: 500;
      color: var(--ink-1);
      margin-top: 2px;
    }}
    .insp-note {{
      font-size: 0.73rem;
      color: var(--ink-2);
      margin-top: 10px;
      line-height: 1.42;
    }}

    /* Hotspots */
    .hotspot-list {{ display: flex; flex-direction: column; gap: 6px; }}
    .hotspot-item {{
      width: 100%;
      text-align: left;
      background: transparent;
      border: 1px solid var(--hairline);
      border-radius: 6px;
      padding: 10px 11px;
      color: var(--ink-1);
      cursor: pointer;
    }}
    .hotspot-item:hover, .hotspot-item.active {{
      background: var(--elevated);
      border-color: var(--hairline-strong);
    }}
    .hs-row {{ display: flex; justify-content: space-between; align-items: baseline; gap: 6px; }}
    .hs-name {{ font-size: 0.8rem; font-weight: 600; }}
    .hs-peak {{
      font-family: "IBM Plex Mono", monospace;
      font-size: 0.7rem;
      color: var(--crimson);
      font-weight: 500;
    }}
    .hs-desc {{ font-size: 0.72rem; color: var(--ink-3); margin-top: 4px; line-height: 1.38; }}
    .hs-stats {{
      display: flex;
      gap: 12px;
      margin-top: 7px;
      font-size: 0.71rem;
      color: var(--ink-2);
    }}
    .hs-stats b {{
      font-family: "IBM Plex Mono", monospace;
      font-weight: 500;
      color: var(--ink-1);
    }}
    .reset-btn {{
      width: 100%;
      background: transparent;
      border: 1px dashed var(--hairline-strong);
      color: var(--ink-2);
      padding: 7px;
      border-radius: 6px;
      font-size: 0.75rem;
      cursor: pointer;
    }}
    .reset-btn:hover {{ color: var(--ink-1); border-color: var(--ochre); }}

    /* Mapa central */
    .map-stage {{ position: relative; width: 100%; height: 100%; min-height: 520px; }}
    #map {{ width: 100%; height: 100%; background: var(--map-bg); }}
    .map-legend {{
      position: absolute;
      bottom: 20px;
      left: 16px;
      z-index: 600;
      background: var(--legend-bg);
      backdrop-filter: blur(8px);
      border: 1px solid var(--hairline-strong);
      border-radius: 6px;
      padding: 10px 12px;
      min-width: 224px;
    }}
    .legend-title {{ font-size: 0.76rem; font-weight: 600; color: var(--ink-1); }}
    .legend-sub {{ font-size: 0.69rem; color: var(--ink-3); margin-top: 2px; margin-bottom: 8px; }}
    .legend-items {{ display: flex; flex-direction: column; gap: 4px; }}
    .legend-row {{ display: flex; align-items: center; gap: 8px; font-size: 0.72rem; color: var(--ink-2); }}
    .swatch {{ width: 14px; height: 10px; border-radius: 2px; flex-shrink: 0; }}

    /* Coluna direita: métricas limpas + gráficos */
    .kpi-grid {{
      display: grid;
      grid-template-columns: repeat(2, 1fr);
      gap: 10px;
    }}
    .kpi-box {{
      background: var(--basalt);
      border: 1px solid var(--hairline);
      border-radius: 6px;
      padding: 10px 12px;
    }}
    .kpi-label {{ font-size: 0.72rem; color: var(--ink-3); }}
    .kpi-val {{
      font-family: "IBM Plex Mono", monospace;
      font-size: 1.2rem;
      font-weight: 500;
      color: var(--ink-1);
      margin-top: 4px;
    }}
    .kpi-sub {{ font-size: 0.7rem; color: var(--ink-3); margin-top: 3px; }}

    .chart-block {{
      padding-top: 12px;
      border-top: 1px solid var(--hairline);
    }}
    .chart-block h3 {{ font-size: 0.82rem; font-weight: 600; color: var(--ink-1); }}
    .chart-block .c-help {{ font-size: 0.72rem; color: var(--ink-3); margin-top: 2px; margin-bottom: 10px; line-height: 1.38; }}

    details.guide {{
      border-top: 1px solid var(--hairline);
      padding-top: 12px;
      font-size: 0.74rem;
      color: var(--ink-2);
      line-height: 1.48;
    }}
    details.guide summary {{
      cursor: pointer;
      font-weight: 600;
      color: var(--ochre);
      list-style: none;
    }}
    details.guide ul {{ margin-top: 8px; padding-left: 16px; display: flex; flex-direction: column; gap: 5px; }}

    @media (max-width: 1180px) {{
      body {{ height: auto; overflow-y: auto; }}
      .observatory {{ grid-template-columns: 1fr; }}
      .map-stage {{ height: 62vh; }}
    }}
  </style>
</head>
<body>
  <header>
    <div>
      <h1>HidroH3<span class="sub">Estresse e competição hídrica na Região Hidrográfica do São Francisco</span></h1>
    </div>
    <div class="header-meta">
      <span>Malha H3 R7 <b>{_fmt_int(k['n_hex_r7'])}</b></span>
      <span>Outorgas ativas <b>{_fmt_int(k['n_outorgas_sup'] + k['n_outorgas_sub'])}</b></span>
      <span>INMET 2017–2026 <b>50,18M</b></span>
      <button id="theme-toggle" class="theme-toggle" onclick="toggleTheme()">Tema: Escuro</button>
    </div>
  </header>

  <div class="observatory">
    <aside class="rail rail-left">
      <section>
        <div class="group-heading">Indicador exibido no mapa</div>
        <div class="metric-list">
          <button id="btn-iech" class="metric-btn active" onclick="setMetric('iech')">
            <div class="m-head"><span class="m-title">IECH composto</span><span class="m-unit">0–100</span></div>
            <div class="m-desc">Combina rede fluvial (35% ICQ), competição setorial e poços (25%), seca INMET (25%) e vulnerabilidade ISH (15%).</div>
          </button>
          <button id="btn-icq" class="metric-btn" onclick="setMetric('icq')">
            <div class="m-head"><span class="m-title">Comprometimento (ICQ)</span><span class="m-unit">Q / Q95%</span></div>
            <div class="m-desc">Razão entre a demanda acumulada de montante (CNARH) e a vazão Q95% da ANA. Destaca os rios mais pressionados.</div>
          </button>
          <button id="btn-z3m" class="metric-btn" onclick="setMetric('z3m')">
            <div class="m-head"><span class="m-title">Anomalia de chuva</span><span class="m-unit">Z-3m</span></div>
            <div class="m-desc">Desvio da precipitação trimestral frente à média histórica do INMET (IDW k=5). Valores negativos indicam seca.</div>
          </button>
        </div>
      </section>

      <section>
        <div class="group-heading">Inspetor de célula</div>
        <div class="inspector">
          <div class="insp-code" id="insp-id">Passe o mouse ou clique em um hexágono</div>
          <div class="insp-row">
            <div><div class="insp-k">IECH</div><div class="insp-v" id="insp-iech">--</div></div>
            <div><div class="insp-k">ICQ</div><div class="insp-v" id="insp-icq">--</div></div>
            <div><div class="insp-k">Z-3m</div><div class="insp-v" id="insp-z3m">--</div></div>
          </div>
          <div class="insp-note" id="insp-note">Cada hexágono H3 R6 (~36 km²) agrega microbacias da BHO 2017 5K ponderadas por área em Albers Equal Area.</div>
        </div>
      </section>

      <section>
        <div class="group-heading">Hotspots monitorados</div>
        <p class="group-sub">Clique em uma região para aproximar o mapa e inspecionar os hexágonos locais.</p>
        <div class="hotspot-list">
          {hotspot_buttons_html}
          <button class="reset-btn" onclick="resetView()">Voltar para a bacia inteira</button>
        </div>
      </section>
    </aside>

    <main class="map-stage">
      <div id="map"></div>
      <div class="map-legend" id="map-legend"></div>
    </main>

    <aside class="rail rail-right">
      <section>
        <div class="group-heading">Resumo da bacia (últimos 12 meses)</div>
        <div class="kpi-grid">
          <div class="kpi-box">
            <div class="kpi-label">IECH médio / pico</div>
            <div class="kpi-val">{k['iech_medio']:.1f} <span style="font-size:0.85rem;color:#d05353">/ {k['iech_pico']:.1f}</span></div>
            <div class="kpi-sub">{_fmt_int(k['hex_alto_estresse'])} cél. com IECH ≥ 50</div>
          </div>
          <div class="kpi-box">
            <div class="kpi-label">Conflito urbano × agro</div>
            <div class="kpi-val">{_fmt_int(k['hex_conflito_urb_agro'])}</div>
            <div class="kpi-sub">Hexágonos com abast. + irrigação</div>
          </div>
          <div class="kpi-box">
            <div class="kpi-label">Outorgas superficiais</div>
            <div class="kpi-val">{_fmt_int(k['n_outorgas_sup'])}</div>
            <div class="kpi-sub">CNARH federal e estadual</div>
          </div>
          <div class="kpi-box">
            <div class="kpi-label">Poços subterrâneos</div>
            <div class="kpi-val">{_fmt_int(k['n_outorgas_sub'])}</div>
            <div class="kpi-sub">Dist. média INMET: {k['dist_media_inmet_km']:.1f} km</div>
          </div>
        </div>
      </section>

      <section class="chart-block">
        <h3>Evolução mensal: IECH e chuva trimestral</h3>
        <div class="c-help">Últimos 24 meses na bacia. Quedas em Z-3m (verde-petróleo) elevam o estresse composto (âmbar).</div>
        <canvas id="tsChart" height="135"></canvas>
      </section>

      <section class="chart-block">
        <h3>Demanda consuntiva por macrosetor</h3>
        <div class="c-help">Vazão contínua equivalente (m³/s) ajustada por horas/dia e dias/mês declarados.</div>
        <canvas id="sectorChart" height="135"></canvas>
      </section>

      <details class="guide">
        <summary>Metodologia e ressalvas dos dados</summary>
        <ul>
          <li><b>Dual-Index (Otto + H3):</b> o escoamento é propagado na rede ottocodificada (BHO 2017 5K) em O(N) e projetado para H3 por tabela-ponte de áreas.</li>
          <li><b>Vazão equivalente:</b> aplica regime de bombeamento mensal para evitar superestimação de 1,8×.</li>
          <li><b>Ressalva:</b> o CNARH reflete o teto legal outorgado/declarado, não vazão hidrometrada em campo.</li>
        </ul>
      </details>
    </aside>
  </div>

  <script>
    const PAYLOAD = {json.dumps(payload, ensure_ascii=False)};
    let currentMetric = 'iech';

    const LEGENDS = {{
      iech: {{
        title: 'IECH composto (0–100)',
        sub: '35% ICQ, 25% competição, 25% clima, 15% ISH',
        items: [
          ['#c43c3c', '≥ 60 — Crítico'],
          ['#d96b38', '45 – 60 — Alto estresse'],
          ['#d4a03c', '30 – 45 — Atenção'],
          ['#4d8b6f', '18 – 30 — Moderado'],
          ['#2d6a6a', '< 18 — Confortável']
        ]
      }},
      icq: {{
        title: 'Comprometimento da rede (ICQ)',
        sub: 'Demanda acumulada de montante / Q95% ANA',
        items: [
          ['#c43c3c', '≥ 0,80 — Crítico / saturado'],
          ['#d96b38', '0,50 – 0,80 — Muito preocupante'],
          ['#d4a03c', '0,20 – 0,50 — Atenção'],
          ['#3d9a8b', '> 0,00 – 0,20 — Baixo'],
          ['#2a2d32', '0,00 — Sem trecho Q95 / zero']
        ]
      }},
      z3m: {{
        title: 'Anomalia pluviométrica (Z-3m)',
        sub: 'Desvios-padrão frente à climatologia INMET',
        items: [
          ['#c43c3c', '≤ -1,5 — Seca severa'],
          ['#d96b38', '-1,5 a -0,8 — Seca moderada'],
          ['#d4a03c', '-0,8 a -0,2 — Abaixo da média'],
          ['#4d8b6f', '-0,2 a +0,5 — Normal'],
          ['#2d6a6a', '> +0,5 — Acima da média']
        ]
      }}
    }};

    const map = L.map('map', {{ preferCanvas: true }}).setView([-13.5, -43.5], 6);
    const esriDark = L.layerGroup([
      L.tileLayer('https://server.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Dark_Gray_Base/MapServer/tile/{{z}}/{{y}}/{{x}}', {{
        attribution: '&copy; Esri | HidroH3 (ANA/INMET)',
        maxZoom: 16
      }}),
      L.tileLayer('https://server.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Dark_Gray_Reference/MapServer/tile/{{z}}/{{y}}/{{x}}', {{
        maxZoom: 16,
        opacity: 0.72
      }})
    ]).addTo(map);
    const esriLight = L.layerGroup([
      L.tileLayer('https://server.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Light_Gray_Base/MapServer/tile/{{z}}/{{y}}/{{x}}', {{
        attribution: '&copy; Esri | HidroH3 (ANA/INMET)',
        maxZoom: 16
      }}),
      L.tileLayer('https://server.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Light_Gray_Reference/MapServer/tile/{{z}}/{{y}}/{{x}}', {{
        maxZoom: 16,
        opacity: 0.82
      }})
    ]);
    const osmBase = L.tileLayer('https://tile.openstreetmap.org/{{z}}/{{x}}/{{y}}.png', {{
      attribution: '&copy; OpenStreetMap | HidroH3',
      maxZoom: 18
    }});
    const esriSat = L.tileLayer('https://server.arcgisonline.com/ArcGIS/rest/services/World_Imagery/MapServer/tile/{{z}}/{{y}}/{{x}}', {{
      attribution: '&copy; Esri World Imagery | HidroH3',
      maxZoom: 17
    }});
    L.control.layers({{
      'Grafite (Esri Dark Gray)': esriDark,
      'Claro (Esri Light Gray)': esriLight,
      'OpenStreetMap': osmBase,
      'Satélite (Esri)': esriSat
    }}, null, {{ position: 'topright' }}).addTo(map);

    function colorFor(val, metric) {{
      if (metric === 'iech') {{
        return val >= 60 ? '#c43c3c' : val >= 45 ? '#d96b38' : val >= 30 ? '#d4a03c' : val >= 18 ? '#4d8b6f' : '#2d6a6a';
      }}
      if (metric === 'icq') {{
        return val >= 0.8 ? '#c43c3c' : val >= 0.5 ? '#d96b38' : val >= 0.2 ? '#d4a03c' : val > 0 ? '#3d9a8b' : '#2a2d32';
      }}
      return val <= -1.5 ? '#c43c3c' : val <= -0.8 ? '#d96b38' : val <= -0.2 ? '#d4a03c' : val <= 0.5 ? '#4d8b6f' : '#2d6a6a';
    }}

    function interpretCell(p) {{
      if (p.iech >= 50) return 'Célula sob alto estresse hídrico: combina pressão de rede (ICQ) e/ou déficit de chuva.';
      if (p.icq >= 0.5) return 'Trecho fluvial com comprometimento elevado frente à disponibilidade Q95% da ANA.';
      if (p.z3m <= -0.8) return 'Déficit pluviométrico relevante nos últimos 3 meses segundo interpolação IDW do INMET.';
      return 'Condição hídrica moderada ou confortável na média dos últimos 12 meses.';
    }}

    function updateInspector(p) {{
      document.getElementById('insp-id').textContent = 'H3 R6 ' + p.h3;
      document.getElementById('insp-iech').textContent = p.iech.toFixed(1).replace('.', ',');
      document.getElementById('insp-icq').textContent = p.icq.toFixed(3).replace('.', ',');
      document.getElementById('insp-z3m').textContent = p.z3m.toFixed(2).replace('.', ',');
      document.getElementById('insp-note').textContent = interpretCell(p);
    }}

    function renderLegend(metric) {{
      const l = LEGENDS[metric];
      const rows = l.items.map(([c, txt]) =>
        `<div class="legend-row"><span class="swatch" style="background:${{c}}"></span><span>${{txt}}</span></div>`
      ).join('');
      document.getElementById('map-legend').innerHTML =
        `<div class="legend-title">${{l.title}}</div><div class="legend-sub">${{l.sub}}</div><div class="legend-items">${{rows}}</div>`;
    }}

    const geoLayer = L.geoJSON(PAYLOAD.geojson_r6, {{
      style: (f) => ({{
        fillColor: colorFor(f.properties[currentMetric], currentMetric),
        fillOpacity: 0.78,
        color: '#141517',
        weight: 0.25
      }}),
      onEachFeature: (f, layer) => {{
        const p = f.properties;
        layer.on('mouseover', () => updateInspector(p));
        layer.on('click', () => updateInspector(p));
        layer.bindTooltip(
          `<b>H3 R6:</b> ${{p.h3}}<br>IECH ${{p.iech}} | ICQ ${{p.icq}} | Z-3m ${{p.z3m}}`,
          {{ sticky: true }}
        );
      }}
    }}).addTo(map);

    renderLegend('iech');

    function setMetric(m) {{
      currentMetric = m;
      ['iech', 'icq', 'z3m'].forEach(k => {{
        document.getElementById('btn-' + k).classList.toggle('active', k === m);
      }});
      renderLegend(m);
      geoLayer.setStyle(f => ({{
        fillColor: colorFor(f.properties[m], m),
        fillOpacity: 0.78,
        color: '#141517',
        weight: 0.25
      }}));
    }}

    function flyToHotspot(lat, lon, zoom, slug) {{
      document.querySelectorAll('.hotspot-item').forEach(b => b.classList.remove('active'));
      const el = document.getElementById('hs-' + slug);
      if (el) el.classList.add('active');
      map.flyTo([lat, lon], zoom, {{ duration: 0.9 }});
    }}

    function resetView() {{
      document.querySelectorAll('.hotspot-item').forEach(b => b.classList.remove('active'));
      map.flyTo([-13.5, -43.5], 6, {{ duration: 0.8 }});
    }}

    const tsChart = new Chart(document.getElementById('tsChart'), {{
      type: 'line',
      data: {{
        labels: PAYLOAD.timeseries.map(d => d.ano_mes),
        datasets: [
          {{ label: 'IECH (0–100)', data: PAYLOAD.timeseries.map(d => d.iech), borderColor: '#d98a3c', tension: 0.25, pointRadius: 2, yAxisID: 'y' }},
          {{ label: 'Z-3m (chuva)', data: PAYLOAD.timeseries.map(d => d.z3m), borderColor: '#3d9a8b', tension: 0.25, pointRadius: 2, yAxisID: 'y1' }}
        ]
      }},
      options: {{
        responsive: true,
        plugins: {{ legend: {{ labels: {{ color: '#a9afb8', boxWidth: 10, font: {{ size: 10 }} }} }} }},
        scales: {{
          x: {{ ticks: {{ color: '#767d87', maxTicksLimit: 6, font: {{ size: 9 }} }}, grid: {{ display: false }} }},
          y: {{ position: 'left', ticks: {{ color: '#d98a3c', font: {{ size: 9 }} }}, grid: {{ color: 'rgba(255,255,255,0.06)' }} }},
          y1: {{ position: 'right', grid: {{ drawOnChartArea: false }}, ticks: {{ color: '#3d9a8b', font: {{ size: 9 }} }} }}
        }}
      }}
    }});

    const sectorChart = new Chart(document.getElementById('sectorChart'), {{
      type: 'bar',
      data: {{
        labels: Object.keys(PAYLOAD.setores_m3s),
        datasets: [{{
          label: 'm³/s eq.',
          data: Object.values(PAYLOAD.setores_m3s),
          backgroundColor: ['#d98a3c', '#525760', '#3d9a8b', '#525760', '#525760', '#525760'],
          borderRadius: 3
        }}]
      }},
      options: {{
        indexAxis: 'y',
        responsive: true,
        plugins: {{ legend: {{ display: false }} }},
        scales: {{
          x: {{ ticks: {{ color: '#767d87', font: {{ size: 9 }} }}, grid: {{ color: 'rgba(255,255,255,0.06)' }} }},
          y: {{ ticks: {{ color: '#eceef0', font: {{ size: 10 }} }}, grid: {{ display: false }} }}
        }}
      }}
    }});

    let currentTheme = localStorage.getItem('hidroh3_theme') || 'dark';
    function applyTheme(theme) {{
      currentTheme = theme;
      document.documentElement.setAttribute('data-theme', theme);
      localStorage.setItem('hidroh3_theme', theme);
      const isDark = theme === 'dark';
      document.getElementById('theme-toggle').textContent = isDark ? 'Tema: Escuro' : 'Tema: Claro';

      if (isDark) {{
        if (map.hasLayer(esriLight)) map.removeLayer(esriLight);
        if (!map.hasLayer(esriDark) && !map.hasLayer(osmBase) && !map.hasLayer(esriSat)) esriDark.addTo(map);
      }} else {{
        if (map.hasLayer(esriDark)) map.removeLayer(esriDark);
        if (!map.hasLayer(esriLight) && !map.hasLayer(osmBase) && !map.hasLayer(esriSat)) esriLight.addTo(map);
      }}

      geoLayer.setStyle(f => ({{
        fillColor: colorFor(f.properties[currentMetric], currentMetric),
        fillOpacity: isDark ? 0.78 : 0.82,
        color: isDark ? '#141517' : '#ffffff',
        weight: 0.25
      }}));

      const gridColor = isDark ? 'rgba(255,255,255,0.06)' : 'rgba(15,23,42,0.08)';
      const tickColor = isDark ? '#767d87' : '#6c737d';
      const labelColor = isDark ? '#eceef0' : '#141517';
      const legendColor = isDark ? '#a9afb8' : '#4b525c';

      tsChart.options.plugins.legend.labels.color = legendColor;
      tsChart.options.scales.x.ticks.color = tickColor;
      tsChart.options.scales.y.grid.color = gridColor;
      tsChart.update();

      sectorChart.options.scales.x.ticks.color = tickColor;
      sectorChart.options.scales.x.grid.color = gridColor;
      sectorChart.options.scales.y.ticks.color = labelColor;
      sectorChart.data.datasets[0].backgroundColor = isDark
        ? ['#d98a3c', '#525760', '#3d9a8b', '#525760', '#525760', '#525760']
        : ['#c26d1f', '#9ca3af', '#0f766e', '#9ca3af', '#9ca3af', '#9ca3af'];
      sectorChart.update();
    }}

    function toggleTheme() {{
      applyTheme(currentTheme === 'dark' ? 'light' : 'dark');
    }}

    applyTheme(currentTheme);
  </script>
</body>
</html>
"""

    out.write_text(html, encoding="utf-8")
    print(f"[APP] Painel interativo gerado em {out} ({round(out.stat().st_size / 1e6, 2)} MB)")
    return out


if __name__ == "__main__":
    build_dashboard_html()
