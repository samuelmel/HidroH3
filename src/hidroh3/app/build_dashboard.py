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
                "Oeste Baiano / Aquífero Urucuia",
                "Fronteira agrícola irrigada com forte migração para poços (3,3× mais poços que captações superficiais).",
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
                "Norte de Minas / Verde Grande",
                "Semiárido mineiro com maior pico de estresse (IECH 78,1) e intensa exploração subterrânea.",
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
                "Submédio São Francisco (Petrolina/Juazeiro)",
                "Polo de fruticultura irrigada com maior concentração de outorgas superficiais e maior IECH médio.",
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
    """Gera o painel HTML interativo em tela cheia (3 colunas) na camada Gold."""
    dirs = ensure_lakehouse_dirs()
    out = output_path or (dirs["gold"] / "hidroh3_sao_francisco_dashboard.html")
    out.parent.mkdir(parents=True, exist_ok=True)

    payload = _query_dashboard_payload()
    k = payload["kpis"]

    hotspot_buttons_html = "\n".join(
        f"""
        <button class="hotspot-btn" onclick="flyToHotspot({h['lat']}, {h['lon']}, {h['zoom']}, '{h['slug']}')" id="hs-{h['slug']}">
          <div class="hs-top">
            <span class="hs-name">{h['nome']}</span>
            <span class="hs-badge">Pico {h['iech_pico']:.1f}</span>
          </div>
          <div class="hs-desc">{h['desc']}</div>
          <div class="hs-meta">
            <span>Sup: <b>{h['n_sup']:,}</b></span>
            <span>Poços: <b>{h['n_sub']:,}</b></span>
            <span>Irrig: <b>{h['q_irrig_m3s']:.1f} m³/s</b></span>
          </div>
        </button>
        """.replace(",", ".")
        for h in payload["hotspots"]
    )

    def _fmt_int(v: int) -> str:
        return f"{v:,}".replace(",", ".")

    html = f"""<!DOCTYPE html>
<html lang="pt-BR">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>HidroH3 — Observatório Geoespacial Dual-Index (São Francisco)</title>
  <link rel="stylesheet" href="https://unpkg.com/leaflet@1.9.4/dist/leaflet.css" />
  <script src="https://unpkg.com/leaflet@1.9.4/dist/leaflet.js"></script>
  <script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.4/dist/chart.umd.min.js"></script>
  <style>
    :root {{
      --abyss: #0b1220;
      --basin-surface: #111c2e;
      --basin-elevated: #17263d;
      --river-line: rgba(148, 163, 184, 0.14);
      --river-line-strong: rgba(56, 189, 248, 0.42);
      --ink-primary: #f8fafc;
      --ink-secondary: #cbd5e1;
      --ink-tertiary: #94a3b8;
      --ink-muted: #64748b;
      --hydro-accent: #38bdf8;
      --stress-warn: #f97316;
      --stress-crit: #dc2626;
      --stress-ok: #22c55e;
    }}
    * {{ box-sizing: border-box; margin: 0; padding: 0; }}
    body {{
      font-family: "Inter", -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
      background: var(--abyss);
      color: var(--ink-primary);
      width: 100vw;
      height: 100vh;
      overflow: hidden;
      display: flex;
      flex-direction: column;
      font-variant-numeric: tabular-nums;
    }}
    header {{
      width: 100%;
      padding: 10px 20px;
      background: var(--basin-surface);
      border-bottom: 1px solid var(--river-line);
      display: flex;
      justify-content: space-between;
      align-items: center;
      gap: 16px;
      flex-shrink: 0;
    }}
    .brand {{ display: flex; align-items: center; gap: 12px; }}
    .brand-dot {{
      width: 10px; height: 10px; border-radius: 50%;
      background: var(--hydro-accent);
      box-shadow: 0 0 12px rgba(56, 189, 248, 0.7);
    }}
    header h1 {{ font-size: 1.05rem; font-weight: 700; letter-spacing: -0.02em; }}
    header .sub {{ font-size: 0.78rem; color: var(--ink-tertiary); margin-top: 2px; }}
    .header-pills {{ display: flex; gap: 8px; align-items: center; flex-wrap: wrap; }}
    .pill {{
      font-size: 0.74rem; color: var(--ink-secondary);
      background: var(--basin-elevated);
      border: 1px solid var(--river-line);
      padding: 4px 10px; border-radius: 999px;
    }}
    .pill strong {{ color: var(--hydro-accent); }}

    .observatory {{
      flex: 1;
      width: 100%;
      display: grid;
      grid-template-columns: 310px 1fr 400px;
      min-height: 0;
    }}
    .rail {{
      background: var(--basin-surface);
      overflow-y: auto;
      padding: 14px;
      display: flex;
      flex-direction: column;
      gap: 14px;
    }}
    .rail-left {{ border-right: 1px solid var(--river-line); }}
    .rail-right {{ border-left: 1px solid var(--river-line); }}

    .section-title {{
      font-size: 0.7rem;
      font-weight: 600;
      text-transform: uppercase;
      letter-spacing: 0.08em;
      color: var(--ink-tertiary);
      margin-bottom: 8px;
    }}

    /* Seletor de camadas com explicação didática */
    .metric-list {{ display: flex; flex-direction: column; gap: 8px; }}
    .metric-btn {{
      width: 100%;
      text-align: left;
      background: var(--abyss);
      border: 1px solid var(--river-line);
      border-radius: 8px;
      padding: 10px 12px;
      color: var(--ink-primary);
      cursor: pointer;
      transition: border-color 0.15s, background 0.15s;
    }}
    .metric-btn:hover {{ background: var(--basin-elevated); }}
    .metric-btn.active {{
      background: var(--basin-elevated);
      border-color: var(--river-line-strong);
      box-shadow: inset 3px 0 0 var(--hydro-accent);
    }}
    .metric-btn .m-title {{ font-size: 0.85rem; font-weight: 600; display: flex; justify-content: space-between; }}
    .metric-btn .m-tag {{ font-size: 0.68rem; color: var(--hydro-accent); font-weight: 500; }}
    .metric-btn .m-help {{ font-size: 0.75rem; color: var(--ink-tertiary); margin-top: 4px; line-height: 1.38; }}

    /* Inspetor de célula */
    .inspector {{
      background: var(--abyss);
      border: 1px solid var(--river-line);
      border-radius: 8px;
      padding: 12px;
    }}
    .insp-id {{ font-family: ui-monospace, Consolas, monospace; font-size: 0.75rem; color: var(--hydro-accent); }}
    .insp-grid {{
      display: grid; grid-template-columns: repeat(3, 1fr); gap: 8px; margin-top: 8px;
    }}
    .insp-stat {{ background: var(--basin-surface); padding: 6px 8px; border-radius: 6px; border: 1px solid var(--river-line); }}
    .insp-stat .l {{ font-size: 0.66rem; color: var(--ink-muted); text-transform: uppercase; }}
    .insp-stat .v {{ font-size: 0.95rem; font-weight: 700; margin-top: 2px; }}
    .insp-note {{ font-size: 0.74rem; color: var(--ink-secondary); margin-top: 8px; line-height: 1.4; }}

    /* Hotspots clicáveis */
    .hotspot-list {{ display: flex; flex-direction: column; gap: 8px; }}
    .hotspot-btn {{
      width: 100%;
      text-align: left;
      background: var(--abyss);
      border: 1px solid var(--river-line);
      border-radius: 8px;
      padding: 10px 11px;
      color: var(--ink-primary);
      cursor: pointer;
      transition: border-color 0.15s, background 0.15s;
    }}
    .hotspot-btn:hover, .hotspot-btn.active {{
      background: var(--basin-elevated);
      border-color: var(--river-line-strong);
    }}
    .hs-top {{ display: flex; justify-content: space-between; align-items: center; gap: 6px; }}
    .hs-name {{ font-size: 0.8rem; font-weight: 600; }}
    .hs-badge {{
      font-size: 0.68rem; font-weight: 700; padding: 2px 6px; border-radius: 4px;
      background: rgba(220, 38, 38, 0.2); color: #fca5a5; white-space: nowrap;
    }}
    .hs-desc {{ font-size: 0.72rem; color: var(--ink-tertiary); margin-top: 4px; line-height: 1.35; }}
    .hs-meta {{ display: flex; gap: 10px; margin-top: 6px; font-size: 0.7rem; color: var(--ink-secondary); }}
    .reset-btn {{
      width: 100%;
      background: transparent;
      border: 1px dashed var(--river-line);
      color: var(--ink-tertiary);
      padding: 6px; border-radius: 6px; font-size: 0.75rem; cursor: pointer;
    }}
    .reset-btn:hover {{ color: var(--ink-primary); border-color: var(--hydro-accent); }}

    /* Mapa central */
    .map-stage {{ position: relative; width: 100%; height: 100%; min-height: 520px; }}
    #map {{ width: 100%; height: 100%; background: #0f172a; }}
    .map-legend {{
      position: absolute;
      bottom: 20px;
      left: 16px;
      z-index: 600;
      background: rgba(11, 18, 32, 0.9);
      backdrop-filter: blur(8px);
      border: 1px solid var(--river-line);
      border-radius: 8px;
      padding: 10px 12px;
      min-width: 220px;
      pointer-events: auto;
    }}
    .legend-title {{ font-size: 0.76rem; font-weight: 700; color: var(--ink-primary); }}
    .legend-sub {{ font-size: 0.68rem; color: var(--ink-tertiary); margin-top: 2px; margin-bottom: 8px; }}
    .legend-items {{ display: flex; flex-direction: column; gap: 4px; }}
    .legend-row {{ display: flex; align-items: center; gap: 8px; font-size: 0.72rem; color: var(--ink-secondary); }}
    .swatch {{ width: 14px; height: 10px; border-radius: 2px; flex-shrink: 0; }}

    /* Painel analítico direito */
    .kpi-grid {{ display: grid; grid-template-columns: repeat(2, 1fr); gap: 8px; }}
    .kpi-card {{
      background: var(--abyss);
      border: 1px solid var(--river-line);
      border-radius: 8px;
      padding: 10px 12px;
    }}
    .kpi-card .k-label {{ font-size: 0.68rem; color: var(--ink-tertiary); text-transform: uppercase; letter-spacing: 0.04em; }}
    .kpi-card .k-val {{ font-size: 1.25rem; font-weight: 700; margin-top: 3px; color: var(--ink-primary); }}
    .kpi-card .k-sub {{ font-size: 0.7rem; color: var(--ink-muted); margin-top: 2px; }}

    .chart-card {{
      background: var(--abyss);
      border: 1px solid var(--river-line);
      border-radius: 8px;
      padding: 12px;
    }}
    .chart-card h3 {{ font-size: 0.82rem; font-weight: 600; color: var(--ink-primary); margin-bottom: 3px; }}
    .chart-card .c-help {{ font-size: 0.72rem; color: var(--ink-tertiary); margin-bottom: 10px; line-height: 1.35; }}

    details.guide {{
      background: var(--abyss);
      border: 1px solid var(--river-line);
      border-radius: 8px;
      padding: 10px 12px;
      font-size: 0.75rem;
      color: var(--ink-secondary);
      line-height: 1.45;
    }}
    details.guide summary {{
      cursor: pointer;
      font-weight: 600;
      color: var(--hydro-accent);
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
    <div class="brand">
      <div class="brand-dot"></div>
      <div>
        <h1>HidroH3 — Observatório de Estresse e Competição Hídrica</h1>
        <div class="sub">Região Hidrográfica do São Francisco · Dual-Index (Otto Pfafstetter ANA BHO 2017 5K + Uber H3 Res 7/6)</div>
      </div>
    </div>
    <div class="header-pills">
      <span class="pill">Malha analítica: <strong>{_fmt_int(k['n_hex_r7'])}</strong> cél. H3 R7</span>
      <span class="pill">Outorgas ativas: <strong>{_fmt_int(k['n_outorgas_sup'] + k['n_outorgas_sub'])}</strong></span>
      <span class="pill">INMET 2017–2026: <strong>50,18M</strong> obs. horárias</span>
    </div>
  </header>

  <div class="observatory">
    <!-- Coluna Esquerda: Controles didáticos + Hotspots + Inspetor -->
    <aside class="rail rail-left">
      <div>
        <div class="section-title">1. Escolha o Indicador no Mapa</div>
        <div class="metric-list">
          <button id="btn-iech" class="metric-btn active" onclick="setMetric('iech')">
            <div class="m-title"><span>IECH — Estresse Composto</span><span class="m-tag">0 a 100</span></div>
            <div class="m-help">Combina rede fluvial (35% ICQ), competição setorial/poços (25%), seca INMET (25%) e vulnerabilidade ISH (15%).</div>
          </button>
          <button id="btn-icq" class="metric-btn" onclick="setMetric('icq')">
            <div class="m-title"><span>ICQ — Comprometimento da Rede</span><span class="m-tag">Demanda / Q95%</span></div>
            <div class="m-help">Razão entre a vazão acumulada de montante (CNARH) e a disponibilidade Q95% da ANA. Mostra os rios sobrecarregados.</div>
          </button>
          <button id="btn-z3m" class="metric-btn" onclick="setMetric('z3m')">
            <div class="m-title"><span>Anomalia Pluviométrica (Z-3m)</span><span class="m-tag">SPI-3 proxy</span></div>
            <div class="m-help">Desvio da chuva trimestral em relação à média histórica INMET (IDW k=5). Valores negativos indicam déficit hídrico.</div>
          </button>
        </div>
      </div>

      <div>
        <div class="section-title">2. Inspetor de Hexágono (Passe ou Clique)</div>
        <div class="inspector" id="inspector">
          <div class="insp-id" id="insp-id">Passe o mouse em um hexágono do mapa</div>
          <div class="insp-grid">
            <div class="insp-stat"><div class="l">IECH</div><div class="v" id="insp-iech">--</div></div>
            <div class="insp-stat"><div class="l">ICQ</div><div class="v" id="insp-icq">--</div></div>
            <div class="insp-stat"><div class="l">Z-3m</div><div class="v" id="insp-z3m">--</div></div>
          </div>
          <div class="insp-note" id="insp-note">Cada célula H3 R6 (~36 km²) agrega as microbacias da BHO 2017 5K ponderadas por área em Albers Equal Area.</div>
        </div>
      </div>

      <div>
        <div class="section-title">3. Navegar para Hotspots Críticos</div>
        <div class="hotspot-list">
          {hotspot_buttons_html}
          <button class="reset-btn" onclick="resetView()">↺ Ver bacia do São Francisco inteira</button>
        </div>
      </div>
    </aside>

    <!-- Coluna Central: Mapa Tela Cheia -->
    <main class="map-stage">
      <div id="map"></div>
      <div class="map-legend" id="map-legend"></div>
    </main>

    <!-- Coluna Direita: KPIs + Gráficos + Guia Metodológico -->
    <aside class="rail rail-right">
      <div>
        <div class="section-title">Resumo Executivo da Bacia (12 meses)</div>
        <div class="kpi-grid">
          <div class="kpi-card">
            <div class="k-label">IECH Médio / Pico</div>
            <div class="k-val">{k['iech_medio']:.1f} <span style="font-size:0.85rem;color:#fca5a5">/ {k['iech_pico']:.1f}</span></div>
            <div class="k-sub">{_fmt_int(k['hex_alto_estresse'])} cél. em alto estresse (≥50)</div>
          </div>
          <div class="kpi-card">
            <div class="k-label">Conflito Urbano × Agro</div>
            <div class="k-val">{_fmt_int(k['hex_conflito_urb_agro'])}</div>
            <div class="k-sub">Hexágonos com abast. público + irrigação</div>
          </div>
          <div class="kpi-card">
            <div class="k-label">Outorgas Superficiais</div>
            <div class="k-val">{_fmt_int(k['n_outorgas_sup'])}</div>
            <div class="k-sub">Captações ativas (CNARH Fed + Est)</div>
          </div>
          <div class="kpi-card">
            <div class="k-label">Poços Subterrâneos</div>
            <div class="k-val">{_fmt_int(k['n_outorgas_sub'])}</div>
            <div class="k-sub">Dist. média INMET: {k['dist_media_inmet_km']:.1f} km</div>
          </div>
        </div>
      </div>

      <div class="chart-card">
        <h3>Evolução Mensal — Estresse (IECH) vs. Chuva (Z-3m)</h3>
        <div class="c-help">Últimos 24 meses na bacia. Quedas em Z-3m (azul) elevam o estresse composto (laranja).</div>
        <canvas id="tsChart" height="135"></canvas>
      </div>

      <div class="chart-card">
        <h3>Demanda Consuntiva Outorgada por Macrosetor</h3>
        <div class="c-help">Vazão contínua equivalente (m³/s) corrigida por horas/dia e dias/mês de operação.</div>
        <canvas id="sectorChart" height="135"></canvas>
      </div>

      <details class="guide">
        <summary>▸ Como interpretar os dados (Metodologia e Ressalvas)</summary>
        <ul>
          <li><b>Dual-Index (Otto + H3):</b> a água escoa na rede ottocodificada da ANA (BHO 2017 5K) via DAG O(N) e é projetada para H3 por tabela-ponte de áreas (Albers Equal Area).</li>
          <li><b>Vazão Real Mensal:</b> evita superestimação de 1,8× ao aplicar horas/dia e dias/mês de bombeamento declarados no CNARH.</li>
          <li><b>Ressalva Hidrológica:</b> CNARH representa teto legal outorgado/declarado, não medição hidrométrica em campo.</li>
        </ul>
      </details>
    </aside>
  </div>

  <script>
    const PAYLOAD = {json.dumps(payload, ensure_ascii=False)};
    let currentMetric = 'iech';

    const LEGENDS = {{
      iech: {{
        title: 'IECH — Estresse Composto (0–100)',
        sub: '35% ICQ + 25% Competição + 25% Clima + 15% ISH',
        items: [
          ['#dc2626', '≥ 60 — Crítico'],
          ['#f97316', '45 – 60 — Alto estresse'],
          ['#eab308', '30 – 45 — Atenção'],
          ['#22c55e', '18 – 30 — Moderado'],
          ['#0ea5e9', '< 18 — Confortável']
        ]
      }},
      icq: {{
        title: 'ICQ — Comprometimento da Rede',
        sub: 'Demanda acumulada de montante / Q95% ANA',
        items: [
          ['#dc2626', '≥ 0,80 — Crítico / saturado'],
          ['#f97316', '0,50 – 0,80 — Muito preocupante'],
          ['#eab308', '0,20 – 0,50 — Atenção'],
          ['#38bdf8', '> 0,00 – 0,20 — Baixo comprometimento'],
          ['#1e293b', '0,00 — Sem trecho Q95 avaliado / zero']
        ]
      }},
      z3m: {{
        title: 'Anomalia Pluviométrica (Z-3m)',
        sub: 'Desvios-padrão em relação à climatologia INMET',
        items: [
          ['#dc2626', '≤ -1,5 — Seca severa'],
          ['#f97316', '-1,5 a -0,8 — Seca moderada'],
          ['#eab308', '-0,8 a -0,2 — Abaixo da média'],
          ['#22c55e', '-0,2 a +0,5 — Normal'],
          ['#0284c7', '> +0,5 — Acima da média']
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
        opacity: 0.78
      }})
    ]).addTo(map);
    const osmBase = L.tileLayer('https://tile.openstreetmap.org/{{z}}/{{x}}/{{y}}.png', {{
      attribution: '&copy; OpenStreetMap | HidroH3 (ANA/INMET)',
      maxZoom: 18
    }});
    const esriSat = L.tileLayer('https://server.arcgisonline.com/ArcGIS/rest/services/World_Imagery/MapServer/tile/{{z}}/{{y}}/{{x}}', {{
      attribution: '&copy; Esri World Imagery | HidroH3',
      maxZoom: 17
    }});
    L.control.layers({{
      'Escuro (Esri Dark Gray)': esriDark,
      'OpenStreetMap': osmBase,
      'Satélite (Esri)': esriSat
    }}, null, {{ position: 'topright' }}).addTo(map);

    function colorFor(val, metric) {{
      if (metric === 'iech') {{
        return val >= 60 ? '#dc2626' : val >= 45 ? '#f97316' : val >= 30 ? '#eab308' : val >= 18 ? '#22c55e' : '#0ea5e9';
      }}
      if (metric === 'icq') {{
        return val >= 0.8 ? '#dc2626' : val >= 0.5 ? '#f97316' : val >= 0.2 ? '#eab308' : val > 0 ? '#38bdf8' : '#1e293b';
      }}
      return val <= -1.5 ? '#dc2626' : val <= -0.8 ? '#f97316' : val <= -0.2 ? '#eab308' : val <= 0.5 ? '#22c55e' : '#0284c7';
    }}

    function interpretCell(p) {{
      if (p.iech >= 50) return 'Célula sob alto estresse hídrico: combina pressão de rede (ICQ) e/ou déficit climático.';
      if (p.icq >= 0.5) return 'Trecho fluvial com alto comprometimento quantitativo frente à vazão Q95% da ANA.';
      if (p.z3m <= -0.8) return 'Déficit pluviométrico relevante nos últimos 3 meses segundo interpolação IDW do INMET.';
      return 'Condição hídrica moderada/confortável na média dos últimos 12 meses.';
    }}

    function updateInspector(p) {{
      document.getElementById('insp-id').textContent = 'Célula H3 R6: ' + p.h3;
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
        fillOpacity: 0.76,
        color: '#0b1220',
        weight: 0.25
      }}),
      onEachFeature: (f, layer) => {{
        const p = f.properties;
        layer.on('mouseover', () => updateInspector(p));
        layer.on('click', () => updateInspector(p));
        layer.bindTooltip(
          `<b>H3 R6:</b> ${{p.h3}}<br><b>IECH:</b> ${{p.iech}} · <b>ICQ:</b> ${{p.icq}} · <b>Z-3m:</b> ${{p.z3m}}`,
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
        fillOpacity: 0.76,
        color: '#0b1220',
        weight: 0.25
      }}));
    }}

    function flyToHotspot(lat, lon, zoom, slug) {{
      document.querySelectorAll('.hotspot-btn').forEach(b => b.classList.remove('active'));
      const el = document.getElementById('hs-' + slug);
      if (el) el.classList.add('active');
      map.flyTo([lat, lon], zoom, {{ duration: 0.9 }});
    }}

    function resetView() {{
      document.querySelectorAll('.hotspot-btn').forEach(b => b.classList.remove('active'));
      map.flyTo([-13.5, -43.5], 6, {{ duration: 0.8 }});
    }}

    new Chart(document.getElementById('tsChart'), {{
      type: 'line',
      data: {{
        labels: PAYLOAD.timeseries.map(d => d.ano_mes),
        datasets: [
          {{ label: 'IECH (0–100)', data: PAYLOAD.timeseries.map(d => d.iech), borderColor: '#f97316', backgroundColor: 'rgba(249,115,22,0.12)', tension: 0.25, pointRadius: 2, yAxisID: 'y' }},
          {{ label: 'Z-3m (chuva)', data: PAYLOAD.timeseries.map(d => d.z3m), borderColor: '#38bdf8', tension: 0.25, pointRadius: 2, yAxisID: 'y1' }}
        ]
      }},
      options: {{
        responsive: true,
        plugins: {{ legend: {{ labels: {{ color: '#cbd5e1', boxWidth: 10, font: {{ size: 10 }} }} }} }},
        scales: {{
          x: {{ ticks: {{ color: '#94a3b8', maxTicksLimit: 6, font: {{ size: 9 }} }}, grid: {{ display: false }} }},
          y: {{ position: 'left', ticks: {{ color: '#f97316', font: {{ size: 9 }} }}, grid: {{ color: 'rgba(148,163,184,0.1)' }} }},
          y1: {{ position: 'right', grid: {{ drawOnChartArea: false }}, ticks: {{ color: '#38bdf8', font: {{ size: 9 }} }} }}
        }}
      }}
    }});

    new Chart(document.getElementById('sectorChart'), {{
      type: 'bar',
      data: {{
        labels: Object.keys(PAYLOAD.setores_m3s),
        datasets: [{{
          label: 'm³/s eq.',
          data: Object.values(PAYLOAD.setores_m3s),
          backgroundColor: ['#f97316', '#64748b', '#38bdf8', '#818cf8', '#22c55e', '#94a3b8'],
          borderRadius: 4
        }}]
      }},
      options: {{
        indexAxis: 'y',
        responsive: true,
        plugins: {{ legend: {{ display: false }} }},
        scales: {{
          x: {{ ticks: {{ color: '#94a3b8', font: {{ size: 9 }} }}, grid: {{ color: 'rgba(148,163,184,0.1)' }} }},
          y: {{ ticks: {{ color: '#e2e8f0', font: {{ size: 10 }} }}, grid: {{ display: false }} }}
        }}
      }}
    }});
  </script>
</body>
</html>
"""

    out.write_text(html, encoding="utf-8")
    print(f"[APP] Painel interativo gerado em {out} ({round(out.stat().st_size / 1e6, 2)} MB)")
    return out


if __name__ == "__main__":
    build_dashboard_html()
