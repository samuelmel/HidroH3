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
        # 1. KPIs executivos do piloto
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

        # 2. Série temporal mensal (24 meses) de IECH médio e anomalia Z-3m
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

        # 3. Diagnóstico dos 3 hotspots clássicos do São Francisco
        hotspots = []
        for label, lat_lo, lat_hi, lon_lo, lon_hi in (
            ("Oeste Baiano / Aquífero Urucuia", -13.5, -11.5, -46.2, -44.5),
            ("Norte de Minas / Verde Grande", -16.8, -14.8, -44.2, -42.5),
            ("Submédio São Francisco (Petrolina/Juazeiro)", -10.0, -8.8, -41.2, -39.8),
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
                    "nome": label,
                    "n_hex": int(hr[0] or 0),
                    "n_sup": int(hr[1] or 0),
                    "n_sub": int(hr[2] or 0),
                    "q_irrig_m3s": float(hr[3] or 0.0),
                    "iech_medio": float(hr[4] or 0.0),
                    "iech_pico": float(hr[5] or 0.0),
                }
            )

        # 4. Camada GeoJSON Res 6 (leve para renderizar 100% da bacia no navegador)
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
            "Abastecimento": float(comp_row[3] or 0.0),
            "Indústria": float(comp_row[4] or 0.0),
            "Mineração": float(comp_row[5] or 0.0),
            "Pecuária/Aquic.": float(comp_row[6] or 0.0),
            "Outros": float(comp_row[7] or 0.0),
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
    """Gera o arquivo HTML interativo em tela cheia na camada Gold."""
    dirs = ensure_lakehouse_dirs()
    out = output_path or (dirs["gold"] / "hidroh3_sao_francisco_dashboard.html")
    out.parent.mkdir(parents=True, exist_ok=True)

    payload = _query_dashboard_payload()
    k = payload["kpis"]
    hotspot_rows_html = "\n".join(
        f"<tr><td>{h['nome']}</td><td>{h['n_sup']:,}</td><td>{h['n_sub']:,}</td>"
        f"<td>{h['q_irrig_m3s']:.2f}</td><td><strong>{h['iech_medio']:.1f}</strong></td>"
        f"<td>{h['iech_pico']:.1f}</td></tr>"
        for h in payload["hotspots"]
    )

    html = f"""<!DOCTYPE html>
<html lang="pt-BR">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>HidroH3 — Painel Geoespacial Dual-Index (São Francisco)</title>
  <link rel="stylesheet" href="https://unpkg.com/leaflet@1.9.4/dist/leaflet.css" />
  <script src="https://unpkg.com/leaflet@1.9.4/dist/leaflet.js"></script>
  <script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.4/dist/chart.umd.min.js"></script>
  <style>
    * {{ box-sizing: border-box; margin: 0; padding: 0; }}
    body {{
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
      background: #0f172a;
      color: #e2e8f0;
      width: 100vw;
      min-height: 100vh;
      overflow-x: hidden;
    }}
    header {{
      width: 100%;
      padding: 14px 24px;
      background: #1e293b;
      border-bottom: 1px solid #334155;
      display: flex;
      justify-content: space-between;
      align-items: center;
      flex-wrap: wrap;
      gap: 12px;
    }}
    header h1 {{ font-size: 1.2rem; font-weight: 700; color: #f8fafc; }}
    header .sub {{ font-size: 0.85rem; color: #94a3b8; }}
    .controls {{ display: flex; gap: 8px; }}
    .controls button {{
      background: #334155;
      color: #e2e8f0;
      border: 1px solid #475569;
      padding: 6px 12px;
      border-radius: 6px;
      cursor: pointer;
      font-size: 0.85rem;
    }}
    .controls button.active {{ background: #0284c7; border-color: #38bdf8; color: #fff; }}
    .kpi-strip {{
      width: 100%;
      display: grid;
      grid-template-columns: repeat(6, 1fr);
      gap: 12px;
      padding: 14px 24px;
      background: #0f172a;
    }}
    .kpi {{
      background: #1e293b;
      border: 1px solid #334155;
      border-radius: 8px;
      padding: 12px 14px;
    }}
    .kpi .label {{ font-size: 0.75rem; color: #94a3b8; text-transform: uppercase; }}
    .kpi .val {{ font-size: 1.35rem; font-weight: 700; color: #f8fafc; margin-top: 4px; }}
    .workspace {{
      width: 100%;
      display: grid;
      grid-template-columns: 1.4fr 1fr;
      gap: 14px;
      padding: 0 24px 24px 24px;
    }}
    #map {{
      width: 100%;
      height: calc(100vh - 205px);
      min-height: 540px;
      border-radius: 10px;
      border: 1px solid #334155;
    }}
    .side-panel {{
      display: flex;
      flex-direction: column;
      gap: 14px;
    }}
    .card {{
      background: #1e293b;
      border: 1px solid #334155;
      border-radius: 10px;
      padding: 14px 16px;
    }}
    .card h2 {{ font-size: 0.95rem; margin-bottom: 10px; color: #f1f5f9; }}
    table {{ width: 100%; border-collapse: collapse; font-size: 0.82rem; }}
    th, td {{ text-align: left; padding: 6px 8px; border-bottom: 1px solid #334155; }}
    th {{ color: #94a3b8; font-weight: 600; }}
    @media (max-width: 1100px) {{
      .kpi-strip {{ grid-template-columns: repeat(3, 1fr); }}
      .workspace {{ grid-template-columns: 1fr; }}
    }}
  </style>
</head>
<body>
  <header>
    <div>
      <h1>HidroH3 — Estresse e Competição Hídrica (Piloto São Francisco)</h1>
      <div class="sub">Arquitetura Dual-Index: Rede Otto Pfafstetter (ANA BHO 2017 5K) + Uber H3 Res 7/6 + INMET IDW + ISH (PNSH)</div>
    </div>
    <div class="controls">
      <button id="btn-iech" class="active" onclick="setMetric('iech')">IECH (0–100)</button>
      <button id="btn-icq" onclick="setMetric('icq')">ICQ Rede</button>
      <button id="btn-z3m" onclick="setMetric('z3m')">Anomalia Z-3m</button>
    </div>
  </header>

  <section class="kpi-strip">
    <div class="kpi"><div class="label">Hexágonos H3 Res 7</div><div class="val">{k['n_hex_r7']:,}</div></div>
    <div class="kpi"><div class="label">IECH Médio / Pico</div><div class="val">{k['iech_medio']:.1f} / {k['iech_pico']:.1f}</div></div>
    <div class="kpi"><div class="label">Outorgas Superficiais</div><div class="val">{k['n_outorgas_sup']:,}</div></div>
    <div class="kpi"><div class="label">Outorgas Subterrâneas</div><div class="val">{k['n_outorgas_sub']:,}</div></div>
    <div class="kpi"><div class="label">Conflito Urbano × Agro</div><div class="val">{k['hex_conflito_urb_agro']:,} cél.</div></div>
    <div class="kpi"><div class="label">Dist. Média INMET</div><div class="val">{k['dist_media_inmet_km']:.1f} km</div></div>
  </section>

  <main class="workspace">
    <div id="map"></div>
    <div class="side-panel">
      <div class="card">
        <h2>Evolução Mensal — IECH Médio e Anomalia Pluviométrica (24 meses)</h2>
        <canvas id="tsChart" height="130"></canvas>
      </div>
      <div class="card">
        <h2>Demanda Consuntiva Outorgada por Macrosetor (m³/s equivalentes)</h2>
        <canvas id="sectorChart" height="120"></canvas>
      </div>
      <div class="card">
        <h2>Hotspots Monitorados — Bacia do São Francisco</h2>
        <table>
          <thead>
            <tr><th>Região</th><th>Sup.</th><th>Poços</th><th>Irrig. (m³/s)</th><th>IECH Méd.</th><th>Pico</th></tr>
          </thead>
          <tbody>
            {hotspot_rows_html}
          </tbody>
        </table>
      </div>
    </div>
  </main>

  <script>
    const PAYLOAD = {json.dumps(payload, ensure_ascii=False)};
    let currentMetric = 'iech';

    const map = L.map('map', {{ preferCanvas: true }}).setView([-13.5, -43.5], 6);
    const esriDark = L.layerGroup([
      L.tileLayer('https://server.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Dark_Gray_Base/MapServer/tile/{{z}}/{{y}}/{{x}}', {{
        attribution: '&copy; Esri | HidroH3 (ANA/INMET)',
        maxZoom: 16
      }}),
      L.tileLayer('https://server.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Dark_Gray_Reference/MapServer/tile/{{z}}/{{y}}/{{x}}', {{
        maxZoom: 16,
        opacity: 0.75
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
      // z3m: negativo = seca (vermelho), positivo = úmido (azul)
      return val <= -1.5 ? '#dc2626' : val <= -0.8 ? '#f97316' : val <= -0.2 ? '#eab308' : val <= 0.5 ? '#22c55e' : '#0284c7';
    }}

    const geoLayer = L.geoJSON(PAYLOAD.geojson_r6, {{
      style: (f) => ({{
        fillColor: colorFor(f.properties[currentMetric], currentMetric),
        fillOpacity: 0.72,
        color: '#0f172a',
        weight: 0.3
      }}),
      onEachFeature: (f, layer) => {{
        const p = f.properties;
        layer.bindTooltip(
          `<b>H3 R6:</b> ${{p.h3}}<br><b>IECH:</b> ${{p.iech}}<br><b>ICQ:</b> ${{p.icq}}<br><b>Z-3m:</b> ${{p.z3m}}`,
          {{ sticky: true }}
        );
      }}
    }}).addTo(map);

    function setMetric(m) {{
      currentMetric = m;
      ['iech', 'icq', 'z3m'].forEach(k => {{
        document.getElementById('btn-' + k).classList.toggle('active', k === m);
      }});
      geoLayer.setStyle(f => ({{
        fillColor: colorFor(f.properties[m], m),
        fillOpacity: 0.72,
        color: '#0f172a',
        weight: 0.3
      }}));
    }}

    new Chart(document.getElementById('tsChart'), {{
      type: 'line',
      data: {{
        labels: PAYLOAD.timeseries.map(d => d.ano_mes),
        datasets: [
          {{ label: 'IECH Médio (0-100)', data: PAYLOAD.timeseries.map(d => d.iech), borderColor: '#f97316', tension: 0.25, yAxisID: 'y' }},
          {{ label: 'Anomalia Z-3m', data: PAYLOAD.timeseries.map(d => d.z3m), borderColor: '#38bdf8', tension: 0.25, yAxisID: 'y1' }}
        ]
      }},
      options: {{
        responsive: true,
        plugins: {{ legend: {{ labels: {{ color: '#cbd5e1' }} }} }},
        scales: {{
          x: {{ ticks: {{ color: '#94a3b8' }} }},
          y: {{ position: 'left', ticks: {{ color: '#f97316' }} }},
          y1: {{ position: 'right', grid: {{ drawOnChartArea: false }}, ticks: {{ color: '#38bdf8' }} }}
        }}
      }}
    }});

    new Chart(document.getElementById('sectorChart'), {{
      type: 'bar',
      data: {{
        labels: Object.keys(PAYLOAD.setores_m3s),
        datasets: [{{ label: 'm³/s eq.', data: Object.values(PAYLOAD.setores_m3s), backgroundColor: '#0284c7' }}]
      }},
      options: {{
        responsive: true,
        plugins: {{ legend: {{ display: false }} }},
        scales: {{
          x: {{ ticks: {{ color: '#94a3b8' }} }},
          y: {{ ticks: {{ color: '#94a3b8' }} }}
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
