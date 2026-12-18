[🇧🇷 Português](README.md) | 🇺🇸 English

<div align="center">

# 💧 HidroH3

### *Dual-Index geospatial lakehouse (ANA Otto Pfafstetter + Uber H3) for water stress and multisector competition analysis in Brazil*

![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white) ![DuckDB](https://img.shields.io/badge/DuckDB-2.0.1-FFF000?logo=duckdb&logoColor=black) ![Polars](https://img.shields.io/badge/Polars-2.2.0-CD792C?logo=polars&logoColor=white) ![dbt-duckdb](https://img.shields.io/badge/dbt--duckdb-1.12.0-FF694B?logo=dbt&logoColor=white) ![Dagster](https://img.shields.io/badge/Dagster-1.13-4F43DD?logo=dagster&logoColor=white) ![Uber H3](https://img.shields.io/badge/Uber_H3-Res_7_%2F_6-000000)

**HidroH3 pairs Brazil's National Water Agency (ANA) Otto Pfafstetter river-network topology (BHO 2017 5K) with the Uber H3 hexagonal grid (Resolution 7 and 6) on DuckDB, Polars, dlt, dbt, and Dagster, running locally on Hilbert-ordered GeoParquet.**

</div>

---

## 🌟 Key Features

### 1. 🧭 Dual-Index Topology (Otto Pfafstetter + Uber H3)
Keeps surface runoff physics on **ANA's** river graph and projects results onto **H3** cells without mixing hydrologically disconnected basins.
- Upstream-to-downstream **O(N)** accumulation over the `NUTRJUS` DAG in [otto_rollup.py](src/hidroh3/spatial/otto_rollup.py), audited with **0 divergences** against ANA's official quadratic SQL rule (Technical Notes 5/2024 and 6/2024).
- Explicit blocking of nested endorheic basins (digit `0` in `cocursodag`) and support for **NT 75/2020** reservoir rules (`FIO_DAGUA`, `REGULARIZA_ONS`, `REGULARIZE` resetting downstream flow to `QDeflu`).
- Independent area-weighted crosswalks in [h3_bridges.py](src/hidroh3/spatial/h3_bridges.py) (`silver_bridge_bho_h3_r7` and `silver_bridge_ish2013_h3_r7`) using **Brazil Albers Equal Area** (`always_xy := true`) with **0 orphan microbasins** via `overlap_bbox` + `ST_PointOnSurface` fallback.

### 2. 🚰 Bronze Ingestion of ANA APIs via dlt and GeoPackages
Ingests official ANA datasets while resolving CRS mismatches, pagination quirks, and PII removal up front.
- [ana_cnarh.py](src/hidroh3/ingest/ana_cnarh.py) paginates all 3 **CNARH** layers (federal surface, state surface, state groundwater) via **dlt** with `outSR=4326` and strips **PII** (`emp_nu_cpfcnpj`, `emp_nm_responsavel`).
- [ana_hydro.py](src/hidroh3/ingest/ana_hydro.py) downloads official **BHO 2017 5K** `.gpkg` files with `.part` resume, **Q95% availability (NT 75/2020)**, the **12 CNRH Hydrographic Regions**, and **ISH (PNSH)** with automatic fallback to `returnIdsOnly=true` + `POST objectIds`.

### 3. 🌦️ INMET Climate Engine in Polars 2.2 + IDW
Parses decades of hourly **INMET** weather station archives directly from yearly ZIP streams in memory.
- [inmet_parser.py](src/hidroh3/ingest/inmet_parser.py) enforces 5 defenses: 8-line station header extraction, `UTF-8`/`Latin-1` fallback, schema-drift harmonization (`2018 → 2019 → 2020+`), sentinel cleaning (`-9999` → `NULL`), and `UTC → local time` alignment.
- [hydro_demand.py](src/hidroh3/spatial/hydro_demand.py) filters stations with **≥ 80%** monthly completeness and interpolates rainfall, **Z-3m (SPI-3 proxy)**, temperature, and humidity onto **114,713 H3 Res 7 cells** via vectorized **IDW** (`k=5, p=2`), flagging low climate confidence beyond **120 km**.

### 4. ⚖️ Real Monthly Demand, ICQ, and Multisector Competition
Prevents demand overestimation and separates aggregate scarcity from intersectoral and aquifer competition.
- Auditable continuous monthly flow cascade ($Q_{\text{eq}} = Q_{\text{dia}} \times H \times N / (D_m \times 86,400)$) in [stg_cnarh_outorgas.sql](dbt_hidroh3/models/staging/stg_cnarh_outorgas.sql), avoiding the **1.80×** overestimation caused by dividing hourly flow by 3,600.
- Computes mean and worst-reach **ICQ** per hexagon, sectoral **Herfindahl–Hirschman Index (HHI)**, conflict diversity (`1 - HHI`), **Urban × Agro** conflict flag, groundwater well pressure, and composite **IECH (0–100)**.

### 5. 🗺️ Hilbert GeoParquet Export and Interactive Observatory
Produces QGIS/BI-ready files and a self-contained full-width HTML observatory that explains every metric inline.
- [export_gold.py](src/hidroh3/spatial/export_gold.py) writes 5 Zstd Parquet/GeoParquet outputs in **Res 7** and **Res 6** sorted by `ST_Hilbert`.
- [build_dashboard.py](src/hidroh3/app/build_dashboard.py) generates a 3-column dark-graphite observatory with a **Leaflet** map (keyless Esri Dark Gray, OpenStreetMap, and Satellite), dynamic legend, live hexagon inspector, and click-to-fly hotspot navigation.

### 6. ⚙️ Dagster 1.13 Orchestration and National Batch Scaling
Supports surgical backfills and memory-safe expansion from the São Francisco pilot to all 12 Brazilian basins.
- [assets.py](orchestration/dagster_app/assets.py) and [definitions.py](orchestration/dagster_app/definitions.py) wrap `dlt`, Polars (`2000`–`2026`, 27 yearly partitions), `@dbt_assets`, and Gold export with a monthly refresh job and schedule.
- [national_batch.py](src/hidroh3/spatial/national_batch.py) discovers all **12 CNRH Hydrographic Regions** and processes BHO–H3 bridges in isolated per-region batches while tracking RSS peaks via `psutil`.

---

## 🏗️ Architecture

Main flow: **ANA REST/GPKG + INMET ZIPs → Bronze Parquet → Silver Dual-Index (Otto DAG + H3 Bridges + IDW) → dbt Gold Marts → Hilbert GeoParquet + HTML Observatory**.

```mermaid
flowchart LR
    A["Official Sources (ANA CNARH, BHO 5K, Q95%, ISH, INMET ZIPs)"] --> B["Bronze Parquet (dlt + Polars 2.2 + DuckDB ST_Read)"]
    B --> C["Silver River Network (otto_rollup O(N) + Q95%)"]
    B --> D["Silver H3 Spatial (bridge_bho_h3_r7 + bridge_ish_h3_r7 + IDW)"]
    C --> E["dbt-duckdb 1.12 (Staging, Intermediate, 5 Gold Marts, 26 Tests)"]
    D --> E
    E --> F["ST_Hilbert GeoParquet (Res 7 and Res 6)"]
    F --> G["Interactive HTML Observatory + QGIS + Dagster 1.13"]
```

---

## 📊 Results

All figures below come from the real **São Francisco Hydrographic Region** pilot and are stored in [metricas_piloto_sao_francisco.json](docs/resultados/metricas_piloto_sao_francisco.json) (Portuguese labels inside charts and JSON).

### Interactive Geospatial Observatory (Full-Width)

<div align="center">

<img src="img/04_painel_interativo.png" alt="Interactive HidroH3 observatory showing the São Francisco H3 map, metric selector, cell inspector, and charts" width="840">

<p><em>Dark-graphite HidroH3 observatory (1600×920): metric explanations and hotspot navigator on the left, 16,821 H3 Res 6 hexagons over Esri Dark Gray in the center, executive KPIs and 24-month charts on the right.</em></p>

</div>

### Consumptive Demand and Climate Dynamics (24 months)

<div align="center">

<img src="img/01_demanda_setores.png" alt="Horizontal bar chart showing irrigation accounting for 824.6 m³/s (81.0%) of permitted consumptive demand in São Francisco" width="760">

<p><em>Irrigation accounts for 824.6 m³/s (81.0%) of equivalent continuous permitted demand, followed by Other (8.3%) and Public Water Supply (7.5%).</em></p>

</div>

<div align="center">

<img src="img/02_serie_mensal_iech_clima.png" alt="24-month time series comparing mean monthly IECH score and 3-month rainfall anomaly Z-3m" width="800">

<p><em>Mean basin IECH tracks 3-month rainfall deficits directly (the April 2025 negative Z-3m dip pushed mean IECH up to 26.6).</em></p>

</div>

### Critical Hotspots and Surface → Groundwater Shift

<div align="center">

<img src="img/03_hotspots_sao_francisco.png" alt="Comparison of surface permits, groundwater wells, and peak IECH across the three São Francisco hotspots" width="820">

<p><em>Western Bahia (Urucuia Aquifer) and Northern Minas (Verde Grande) concentrate groundwater well pressure (up to 3.3× more wells than surface permits), while the Sub-Middle São Francisco leads in surface abstractions.</em></p>

</div>

| Metric (São Francisco Pilot) | Measured Value | Source |
| :--- | :---: | :--- |
| Analytical H3 hexagons (Res 7 / Res 6) | **114,713** / **16,821** | `dim_h3_malha_r7` / `gold_estresse_hidrico_h3_r6_12m` |
| BHO 2017 5K microbasins mapped (orphans) | **54,673** (**0**) | `silver_bridge_bho_h3_r7` |
| INMET hourly observations (2017–2026) | **50,182,680** (702 stations) | `data/bronze/inmet/` |
| Active permits in basin (Surface / Wells) | **32,714** / **24,713** | `fct_competicao_setorial_h3` |
| High-stress hexagons (`IECH ≥ 50`) / Peak | **6,016** / **78.1** | `gold_estresse_hidrico_h3_r7_12m` |
| Direct Urban × Agro conflict hexagons | **2,212** | `fct_competicao_setorial_h3` |
| Mean distance to nearest valid INMET station | **74.2 km** | `silver_inmet_idw_h3_mensal` |

---

## 🧠 Project Design and Analytical Interpretation

### How the codebase was engineered (from architecture to real pilot)
The core design goal was avoiding the most frequent flaw in H3-based water studies: treating hexagons as autonomous hydrological units, which mixes users from disconnected basins. The pipeline was built as a **local-first Dual-Index lakehouse** (Python 3.12, `uv`, `dlt`, `Polars 2.2`, `DuckDB 2.0.1`, `dbt-duckdb 1.12`, and `Dagster 1.13`) around three engineering decisions:
- **Physics on the river graph, analytics on the grid:** upstream-to-downstream accumulation runs in **O(N)** over the BHO 2017 5K `NUTRJUS` DAG with explicit digit-`0` endorheic blocking and NT 75/2020 reservoir rules (`QDeflu`), and is then projected onto H3 via an **Albers Equal Area** crosswalk.
- **Resolving BHO version drift:** because ISH (PNSH) uses BHO 2013 while Q95% uses BHO 2017 5K, each dataset has its own independent spatial bridge to H3 Res 7 (**0** orphan microbasins).
- **Real monthly flow and Bronze hygiene:** CNARH demand uses monthly operating schedules ($Q_{\text{dia}} \times H \times N$) to prevent the **1.80×** overestimation of dividing by 3,600, while the INMET parser enforces 5 defenses (8-line headers, `UTF-8`/`Latin-1`, `2018→2019→2020+` schema drift, `-9999 → NULL`, and `UTC → local time`).

### Hydrological interpretation of the São Francisco findings
- **Agriculture dominates demand with direct local competition:** irrigation represents **824.6 m³/s** (**81.0%** of equivalent permitted consumptive flow) versus **76.4 m³/s** (7.5%) for public supply, producing **2,212 H3 Res 7 cells** with direct Urban × Agro overlap.
- **Dendritic river stress amplified by drought cycles:** network commitment (`ICQ`) traces the exact river stems where accumulated upstream demand compresses `Q95%`, while 3-month rainfall deficits (such as April 2025 negative `Z-3m`) lift composite **IECH** across the basin.
- **Two distinct hotspot regimes:** **Western Bahia (Urucuia Aquifer)** and **Northern Minas (Verde Grande)** show strong groundwater substitution (**1,482 wells vs. 455 surface permits** in Urucuia; **2,342 wells** and peak **IECH 78.1** in Verde Grande), whereas the **Sub-Middle São Francisco (Petrolina/Juazeiro)** operates under intense surface abstraction (**3,032 surface permits** vs. 51 wells) with the highest mean IECH among the three poles (**28.2**).

---

## ⚡ Quickstart

> **Windows PowerShell note:** GNU `make` is not installed by default on Windows. Use the cross-platform CLI `uv run hidroh3 <command>` matching every `Makefile` target.

### 1. Install environment and verify DuckDB + `spatial` & `h3` extensions
```powershell
uv sync --extra dev --extra dagster
uv run hidroh3 verify-env
```

### 2. Ingest real São Francisco pilot data (ANA + INMET 2017–2026)
```powershell
uv run hidroh3 ingest-ana
uv run hidroh3 ingest-inmet
```

### 3. Build Silver Dual-Index, run dbt Gold, and export GeoParquet + Dashboard
```powershell
uv run hidroh3 build-silver
uv run hidroh3 build-demand
cd dbt_hidroh3; uv run dbt seed --profiles-dir .; uv run dbt run --profiles-dir .; uv run dbt test --profiles-dir .; cd ..
uv run hidroh3 export-geo
uv run hidroh3 build-dashboard
uv run hidroh3 graficos
```

### 4. Open the interactive observatory or start Dagster locally
- **HTML Observatory:** open `data/gold/hidroh3_sao_francisco_dashboard.html` directly in your browser.
- **Dagster UI (local `127.0.0.1:3000`):**
```powershell
uv run hidroh3 dagster-dev
```

---

## 💻 Usage Examples

Real output from environment verification (`uv run hidroh3 verify-env`):
```text
=== HidroH3 Fase 0 — Verificação de Ambiente ===
Python: 3.12.15 | DuckDB: 2.0.1 | Polars: 2.2.0
  extensão h3: installed=True, loaded=True, version=v2.0.1
  extensão spatial: installed=True, loaded=True, version=v2.0.1
Teste Brasília (-15.793889, -47.882778): H3 R7=87818a92bffffff (área=5.2116 km²)
Status: OK
```

Real output from Gold export (`uv run hidroh3 export-geo`):
```text
[GOLD] dim_h3_malha_r7: 114,713 linhas (14.32 MB) -> dim_h3_malha_r7.parquet
[GOLD] gold_competicao_setorial_h3_r7: 114,713 linhas (12.2 MB) -> gold_competicao_setorial_h3_r7.parquet
[GOLD] gold_estresse_hidrico_h3_r7_12m: 114,713 linhas (14.16 MB) -> gold_estresse_hidrico_h3_r7_12m.parquet
[GOLD] gold_estresse_hidrico_h3_r6_12m: 16,821 linhas (1.26 MB) -> gold_estresse_hidrico_h3_r6_12m.parquet
[GOLD] fct_estresse_hidrico_h3_mensal: 2,753,112 linhas (88.11 MB) -> fct_estresse_hidrico_h3_mensal.parquet
```

---

## 🧪 Automated Tests

```powershell
uv run hidroh3 test
cd dbt_hidroh3; uv run dbt test --profiles-dir .; cd ..
```

- **pytest (`23/23` passing):** validates Phase 0 (DuckDB 2.0.1, `spatial`, `h3`, `lat/lon` order, Albers), Phase 1 (PII stripping, 0 `-9999` sentinels across 50.18M INMET rows, Brazil bbox), Phase 2 (0 divergences between DAG and ANA SQL, digit `0` endorheic blocking, `QDeflu` reset, mass conservation `SUM(weight)=1`, 0 orphans, monotonicity), Phase 3 (1.80× flow formula, IECH bounds, hotspot pressure), and Phase 4 (Dagster definitions, 12 CNRH regions, HTML observatory). Tests requiring local Parquet files skip cleanly on fresh clones.
- **dbt (`26/26` passing):** 5 singular SQL assertions (`assert_coords_brazil_bbox`, `assert_no_inmet_sentinels`, `assert_bridge_mass_conservation`, `assert_icq_hhi_ish_bounds`, `assert_ish_minimo_high_vulnerability`) plus 21 schema tests (`not_null`/`unique`).

---

## 🗂️ Repository Structure

```text
HidroH3/
├── config/                 # Scope, CRS, IECH weights, and climate parameters (basins.yml)
├── data/                   # Local lakehouse ignored by Git (raw, bronze, silver, gold, warehouse)
├── dbt_hidroh3/            # dbt-duckdb 1.12 project (seeds, staging, intermediate, marts, tests)
├── docs/resultados/        # Committed pilot metrics JSON for reproducible charts
├── img/                    # Generated matplotlib charts and real observatory screenshot
├── orchestration/          # Dagster 1.13 partitioned assets, jobs, and schedules
├── scripts/                # Reproducible chart generator (gerar_graficos.py)
├── src/hidroh3/            # Python package (ingest/, spatial/, app/, config.py, cli.py)
├── tests/                  # Phase 0–4 pytest suite (23 tests)
├── Makefile                # Deterministic shortcuts for Linux/macOS
└── pyproject.toml          # Pinned Python 3.12 dependencies managed by uv
```

---

## 📚 Documentation

- [São Francisco pilot real metrics (JSON, Portuguese keys)](docs/resultados/metricas_piloto_sao_francisco.json)
- [Basin scopes, CRS, and IECH weights](config/basins.yml)
- [Reproducible chart generation script](scripts/gerar_graficos.py)

---

## 🚧 Limitations and Next Steps

- **Permitted vs. metered demand:** CNARH reflects legally authorized/declared caps rather than field-metered withdrawals, and state registry integration varies across Brazil.
- **Executed scope:** the full pipeline has been executed and verified on the **São Francisco Hydrographic Region** (2017–2026); nationwide execution (12 CNRH regions + INMET 2000–2026) is implemented in `national_batch.py` and Dagster but not yet materialized on local disk.
- **Semi-arid rainfall skewness:** `z_precip` currently uses a Gaussian Z-score over 10 years; the next cycle upgrades to a Gamma-fitted SPI over 26+ years (2000–2026) and optional satellite/reanalysis rainfall grids.

---

**Samuel** · Technical portfolio and study project in geospatial data engineering, computational hydrology, and local-first lakehouse architecture. Public data credits: **ANA / SNIRH** (CNARH, BHO 2017 5K, Q95% availability, PNSH/ISH) and **INMET**; spatial grid by **Uber H3**.

[🇧🇷 Português](README.md) | 🇺🇸 English
