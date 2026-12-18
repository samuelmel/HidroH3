🇧🇷 Português | [🇺🇸 English](README_EN.md)

<div align="center">

# 💧 HidroH3

### *Lakehouse geoespacial Dual-Index (Otto Pfafstetter ANA + Uber H3) para análise de estresse e competição hídrica no Brasil*

![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white) ![DuckDB](https://img.shields.io/badge/DuckDB-2.0.1-FFF000?logo=duckdb&logoColor=black) ![Polars](https://img.shields.io/badge/Polars-2.2.0-CD792C?logo=polars&logoColor=white) ![dbt-duckdb](https://img.shields.io/badge/dbt--duckdb-1.12.0-FF694B?logo=dbt&logoColor=white) ![Dagster](https://img.shields.io/badge/Dagster-1.13-4F43DD?logo=dagster&logoColor=white) ![Uber H3](https://img.shields.io/badge/Uber_H3-Res_7_%2F_6-000000)

**O HidroH3 combina a topologia de rede fluvial ottocodificada da ANA (BHO 2017 5K) com a grade hexagonal Uber H3 (Resolução 7 e 6) sobre DuckDB, Polars, dlt, dbt e Dagster, operando localmente em GeoParquet ordenado por curva de Hilbert.**

</div>

---

## 🌟 Principais Funcionalidades

### 1. 🧭 Topologia Dual-Index (Otto Pfafstetter + Uber H3)
Mantém a física do escoamento superficial na rede da **ANA** e projeta os resultados para hexágonos **H3** sem misturar bacias sem conexão hidráulica.
- Propagação montante para jusante em **O(N)** sobre o grafo `NUTRJUS` em [otto_rollup.py](src/hidroh3/spatial/otto_rollup.py), auditada com **0 divergências** contra o SQL quadrático oficial das Notas Técnicas 5/2024 e 6/2024 da ANA.
- Bloqueio explícito de bacias endorreicas internas (dígito `0` em `cocursodag`) e suporte às regras de barramento da **NT 75/2020** (`FIO_DAGUA`, `REGULARIZA_ONS`, `REGULARIZE` com reinício por `QDeflu`).
- Tabelas-ponte independentes em [h3_bridges.py](src/hidroh3/spatial/h3_bridges.py) (`silver_bridge_bho_h3_r7` e `silver_bridge_ish2013_h3_r7`) com projeção **Albers Equal Area Brasil** (`always_xy := true`) e **0 microbacias órfãs** via `overlap_bbox` + fallback `ST_PointOnSurface`.

### 2. 🚰 Ingestão Bronze de APIs da ANA via dlt e GeoPackages
Consome as bases oficiais da ANA tratando diferenças de CRS, limites de paginação e privacidade já na entrada.
- [ana_cnarh.py](src/hidroh3/ingest/ana_cnarh.py) pagina via **dlt** as 3 camadas do **CNARH** (federais superficiais, estaduais superficiais e estaduais subterrâneas) em `outSR=4326` e remove **PII** (`emp_nu_cpfcnpj`, `emp_nm_responsavel`).
- [ana_hydro.py](src/hidroh3/ingest/ana_hydro.py) baixa com retomada (`.part`) os `.gpkg` oficiais da **BHO 2017 5K**, a tabela de **Q95% (NT 75/2020)**, as **12 Regiões Hidrográficas (CNRH)** e o **ISH (PNSH)** com fallback automático para `returnIdsOnly=true` + `POST objectIds`.

### 3. 🌦️ Motor Climático INMET em Polars 2.2 + IDW
Processa décadas de séries horárias do **INMET** direto dos ZIPs anuais em memória, sem extrair milhares de CSVs no disco.
- [inmet_parser.py](src/hidroh3/ingest/inmet_parser.py) aplica 5 defesas: extração das 8 linhas de metadados, fallback `UTF-8`/`Latin-1`, harmonização de schema drift (`2018 → 2019 → 2020+`), remoção de sentinelas (`-9999` → `NULL`) e ajuste `UTC → hora local`.
- [hydro_demand.py](src/hidroh3/spatial/hydro_demand.py) consolida estações com completude **≥ 80%** e interpola chuva, **Z-3m (SPI-3 proxy)**, temperatura e umidade para **114.713 hexágonos Res 7** via **IDW** (`k=5, p=2`) com flag de baixa confiança climática acima de **120 km**.

### 4. ⚖️ Demanda Real Mensal, ICQ e Competição Multissetorial
Evita superestimações de demanda e separa escassez agregada de disputa entre setores e aquíferos.
- Cascata auditável de vazão contínua equivalente mensal ($Q_{\text{eq}} = Q_{\text{dia}} \times H \times N / (D_m \times 86.400)$) em [stg_cnarh_outorgas.sql](dbt_hidroh3/models/staging/stg_cnarh_outorgas.sql), evitando o erro de **1,80×** da divisão simples por 3.600.
- Calcula **ICQ** médio e pior trecho por hexágono, **Índice de Herfindahl–Hirschman (HHI)** setorial, diversidade de conflito (`1 - HHI`), flag de conflito **Urbano × Agro**, pressão de poços subterrâneos e o composto **IECH (0–100)**.

### 5. 🗺️ Exportação GeoParquet Hilbert e Observatório Interativo
Entrega arquivos prontos para QGIS/BI e um painel HTML autônomo em tela cheia que explica cada indicador ao usuário.
- [export_gold.py](src/hidroh3/spatial/export_gold.py) exporta 5 arquivos Parquet/GeoParquet Zstd em **Res 7** e **Res 6** ordenados por `ST_Hilbert`.
- [build_dashboard.py](src/hidroh3/app/build_dashboard.py) gera um observatório de 3 colunas em tema escuro grafite com mapa **Leaflet** (Esri Dark Gray sem API key, OpenStreetMap e Satélite), legenda dinâmica, inspetor de hexágono e navegação direta para hotspots.

### 6. ⚙️ Orquestração Dagster 1.13 e Escala Nacional em Lotes
Permite backfills cirúrgicos e expansão controlada do piloto do São Francisco para o Brasil inteiro.
- [assets.py](orchestration/dagster_app/assets.py) e [definitions.py](orchestration/dagster_app/definitions.py) encapsulam `dlt`, Polars (`2000`–`2026`, 27 partições anuais), `@dbt_assets` e exportação Gold com job e schedule mensal.
- [national_batch.py](src/hidroh3/spatial/national_batch.py) lista as **12 Regiões Hidrográficas do CNRH** e processa pontes BHO–H3 em lotes isolados monitorando RSS via `psutil`.

---

## 🏗️ Arquitetura

Fluxo principal: **ANA REST/GPKG + INMET ZIP → Bronze Parquet → Silver Dual-Index (Otto DAG + Pontes H3 + IDW) → dbt Gold Marts → GeoParquet Hilbert + Observatório HTML**.

```mermaid
flowchart LR
    A["Fontes Oficiais (ANA CNARH, BHO 5K, Q95%, ISH, INMET ZIPs)"] --> B["Bronze Parquet (dlt + Polars 2.2 + DuckDB ST_Read)"]
    B --> C["Silver Rede Fluvial (otto_rollup O(N) + Q95%)"]
    B --> D["Silver Espacial H3 (bridge_bho_h3_r7 + bridge_ish_h3_r7 + IDW)"]
    C --> E["dbt-duckdb 1.12 (Staging, Intermediate, 5 Gold Marts, 26 Testes)"]
    D --> E
    E --> F["GeoParquet ST_Hilbert (Res 7 e Res 6)"]
    F --> G["Observatório Interativo HTML + QGIS + Dagster 1.13"]
```

---

## 📊 Resultados

Todos os resultados abaixo foram extraídos do piloto real na **Região Hidrográfica do São Francisco** e salvos em [metricas_piloto_sao_francisco.json](docs/resultados/metricas_piloto_sao_francisco.json).

### Observatório Geoespacial Interativo (Tela Cheia)

<div align="center">

<img src="img/04_painel_interativo.png" alt="Observatório interativo HidroH3 exibindo mapa H3 da bacia do São Francisco, seletor de métricas, inspetor de célula e gráficos" width="840">

<p><em>Observatório HidroH3 em tema escuro grafite (1600×920): seletor didático de camadas (IECH, ICQ, Z-3m) e hotspots à esquerda, 16.821 hexágonos H3 Res 6 sobre Esri Dark Gray ao centro, KPIs e gráficos de 24 meses à direita.</em></p>

</div>

### Demanda Consuntiva e Dinâmica Climática (24 meses)

<div align="center">

<img src="img/01_demanda_setores.png" alt="Gráfico de barras horizontais mostrando a irrigação com 824,6 m³/s (81,0%) da demanda consuntiva outorgada no São Francisco" width="760">

<p><em>A irrigação concentra 824,6 m³/s (81,0%) da vazão contínua equivalente outorgada na bacia, seguida por Outros (8,3%) e Abastecimento Público (7,5%).</em></p>

</div>

<div align="center">

<img src="img/02_serie_mensal_iech_clima.png" alt="Série temporal de 24 meses comparando o IECH médio mensal e a anomalia pluviométrica trimestral Z-3m" width="800">

<p><em>O IECH médio da bacia reage diretamente aos períodos de déficit pluviométrico trimestral (Z-3m negativo em abril/2025 elevou o IECH médio para 26,6).</em></p>

</div>

### Hotspots Críticos e Substituição Superficial → Subterrânea

<div align="center">

<img src="img/03_hotspots_sao_francisco.png" alt="Comparação de outorgas superficiais, poços subterrâneos e pico de IECH nos três hotspots do São Francisco" width="820">

<p><em>Oeste Baiano (Aquífero Urucuia) e Norte de Minas (Verde Grande) concentram pressão em poços subterrâneos (até 3,3× mais poços que captações superficiais), enquanto o Submédio lidera em outorgas superficiais.</em></p>

</div>

| Indicador (Piloto São Francisco) | Valor Medido | Origem |
| :--- | :---: | :--- |
| Hexágonos H3 analíticos (Res 7 / Res 6) | **114.713** / **16.821** | `dim_h3_malha_r7` / `gold_estresse_hidrico_h3_r6_12m` |
| Microbacias BHO 2017 5K mapeadas (órfãs) | **54.673** (**0**) | `silver_bridge_bho_h3_r7` |
| Observações horárias INMET (2017–2026) | **50.182.680** (702 estações) | `data/bronze/inmet/` |
| Outorgas ativas na bacia (Superficiais / Poços) | **32.714** / **24.713** | `fct_competicao_setorial_h3` |
| Hexágonos em alto estresse (`IECH ≥ 50`) / Pico | **6.016** / **78,1** | `gold_estresse_hidrico_h3_r7_12m` |
| Hexágonos com conflito direto Urbano × Agro | **2.212** | `fct_competicao_setorial_h3` |
| Distância média até estação INMET válida | **74,2 km** | `silver_inmet_idw_h3_mensal` |

---

## 🧠 Concepção do Projeto e Interpretação da Análise

### Como o código foi projetado (da arquitetura ao piloto real)
O ponto de partida foi evitar a falha mais comum em análises hídricas com Uber H3: tratar o hexágono como unidade hidrológica autônoma, misturando usuários de bacias sem conexão hidráulica. Por isso o pipeline foi estruturado como um **lakehouse local-first Dual-Index** (Python 3.12, `uv`, `dlt`, `Polars 2.2`, `DuckDB 2.0.1`, `dbt-duckdb 1.12` e `Dagster 1.13`) orientado por cinco decisões de engenharia aplicadas desde o início:
- **Física na rede, análise na grade:** a acumulação montante para jusante roda em **O(N)** sobre o grafo `NUTRJUS` da BHO 2017 5K com bloqueio explícito do dígito `0` (bacias endorreicas internas) e suporte a barramentos regularizadores (`QDeflu`, NT 75/2020), sendo só então projetada para H3 por tabela-ponte em **Albers Equal Area**.
- **Descompasso entre gerações da BHO:** como o ISH (PNSH) ancora na BHO 2013 e a Q95% na BHO 2017 5K, cada base ganhou sua própria ponte espacial para H3 Res 7 (`0` microbacias órfãs).
- **Vazão real e saneamento na Bronze:** a demanda do CNARH usa regime operacional mensal ($Q_{\text{dia}} \times H \times N$) para evitar a superestimação de **1,80×** da divisão simples por 3.600, enquanto o parser INMET aplica 5 defesas (metadados em 8 linhas, `UTF-8`/`Latin-1`, schema drift `2018→2019→2020+`, `-9999 → NULL` e `UTC → hora local`).

### Interpretação hidrológica dos resultados (São Francisco)
- **Demanda concentrada na irrigação com conflito local:** a irrigação soma **824,6 m³/s** (**81,0%** da vazão consuntiva outorgada), contra **76,4 m³/s** (7,5%) do abastecimento público, gerando **2.212 hexágonos Res 7** onde uso urbano e irrigação disputam diretamente a mesma célula.
- **Espinha dendrítica sensível a ciclos secos:** no mapa, o comprometimento (`ICQ`) acompanha os eixos fluviais onde a demanda acumulada de montante comprime a `Q95%`, e déficits trimestrais de chuva (`Z-3m` negativo em abril/2025) elevam o estresse composto (**IECH**) na bacia inteira.
- **Dois regimes opostos nos hotspots:** o **Oeste Baiano (Aquífero Urucuia)** e o **Norte de Minas (Verde Grande)** evidenciam migração para água subterrânea (**1.482 poços vs. 455 superficiais** no Urucuia; **2.342 poços** e pico de **IECH 78,1** no Verde Grande), enquanto o **Submédio São Francisco (Petrolina/Juazeiro)** concentra captações superficiais (**3.032 superficiais** vs. 51 poços) e registra o maior IECH médio dos três polos (**28,2**).

---

## ⚡ Quickstart

> **Nota para Windows PowerShell:** o utilitário `make` não vem instalado por padrão no Windows. Use a CLI nativa `uv run hidroh3 <comando>` equivalente a todos os alvos do `Makefile`.

### 1. Instalar ambiente e validar DuckDB + extensões `spatial` e `h3`
```powershell
uv sync --extra dev --extra dagster
uv run hidroh3 verify-env
```

### 2. Ingerir dados reais do piloto do São Francisco (ANA + INMET 2017–2026)
```powershell
uv run hidroh3 ingest-ana
uv run hidroh3 ingest-inmet
```

### 3. Construir Silver Dual-Index, rodar dbt Gold e exportar GeoParquets + Painel
```powershell
uv run hidroh3 build-silver
uv run hidroh3 build-demand
cd dbt_hidroh3; uv run dbt seed --profiles-dir .; uv run dbt run --profiles-dir .; uv run dbt test --profiles-dir .; cd ..
uv run hidroh3 export-geo
uv run hidroh3 build-dashboard
uv run hidroh3 graficos
```

### 4. Abrir o painel interativo ou subir o Dagster local
- **Painel HTML:** abra `data/gold/hidroh3_sao_francisco_dashboard.html` diretamente no navegador.
- **Dagster UI (local `127.0.0.1:3000`):**
```powershell
uv run hidroh3 dagster-dev
```

---

## 💻 Exemplos de Uso

Saída real da verificação de ambiente (`uv run hidroh3 verify-env`):
```text
=== HidroH3 Fase 0 — Verificação de Ambiente ===
Python: 3.12.15 | DuckDB: 2.0.1 | Polars: 2.2.0
  extensão h3: installed=True, loaded=True, version=v2.0.1
  extensão spatial: installed=True, loaded=True, version=v2.0.1
Teste Brasília (-15.793889, -47.882778): H3 R7=87818a92bffffff (área=5.2116 km²)
Status: OK
```

Saída real da exportação Gold (`uv run hidroh3 export-geo`):
```text
[GOLD] dim_h3_malha_r7: 114,713 linhas (14.32 MB) -> dim_h3_malha_r7.parquet
[GOLD] gold_competicao_setorial_h3_r7: 114,713 linhas (12.2 MB) -> gold_competicao_setorial_h3_r7.parquet
[GOLD] gold_estresse_hidrico_h3_r7_12m: 114,713 linhas (14.16 MB) -> gold_estresse_hidrico_h3_r7_12m.parquet
[GOLD] gold_estresse_hidrico_h3_r6_12m: 16,821 linhas (1.26 MB) -> gold_estresse_hidrico_h3_r6_12m.parquet
[GOLD] fct_estresse_hidrico_h3_mensal: 2,753,112 linhas (88.11 MB) -> fct_estresse_hidrico_h3_mensal.parquet
```

---

## 🧪 Testes Automatizados

```powershell
uv run hidroh3 test
cd dbt_hidroh3; uv run dbt test --profiles-dir .; cd ..
```

- **pytest (`23/23` passando):** valida contratos da Fase 0 (DuckDB 2.0.1, `spatial`, `h3`, ordem `lat/lon`, Albers), Fase 1 (remoção de PII, 0 sentinelas `-9999` em 50,18M linhas do INMET, bbox Brasil), Fase 2 (equivalência DAG vs. SQL ANA com 0 divergências, bloqueio do dígito `0`, regra `QDeflu`, conservação de massa `SUM(weight)=1`, 0 órfãs e monotonicidade), Fase 3 (fórmula 1,80×, intervalos IECH e pressão nos hotspots) e Fase 4 (carregamento do Dagster, 12 RHs e HTML do painel). Testes sobre Parquets locais são pulados automaticamente em ambientes sem carga prévia.
- **dbt (`26/26` passando):** 5 testes singulares (`assert_coords_brazil_bbox`, `assert_no_inmet_sentinels`, `assert_bridge_mass_conservation`, `assert_icq_hhi_ish_bounds`, `assert_ish_minimo_high_vulnerability`) e 21 testes de esquema (`not_null`/`unique`).

---

## 🗂️ Estrutura do Repositório

```text
HidroH3/
├── config/                 # Parametrização de escopos, CRS, pesos do IECH e clima (basins.yml)
├── data/                   # Lakehouse local fora do Git (raw, bronze, silver, gold, warehouse)
├── dbt_hidroh3/            # Projeto dbt-duckdb 1.12 (seeds, staging, intermediate, marts, tests)
├── docs/resultados/        # Métricas reais exportadas do piloto para reprodutibilidade dos gráficos
├── img/                    # Gráficos gerados por script e captura real do observatório HTML
├── orchestration/          # Assets particionados, jobs e schedules do Dagster 1.13
├── scripts/                # Geração reprodutível de gráficos matplotlib (gerar_graficos.py)
├── src/hidroh3/            # Pacote Python (ingest/, spatial/, app/, config.py, cli.py)
├── tests/                  # Suíte pytest das Fases 0 a 4 (23 testes)
├── Makefile                # Atalhos determinísticos para Linux/macOS
└── pyproject.toml          # Dependências fixadas em Python 3.12 gerenciadas pelo uv
```

---

## 📚 Documentação

- [Métricas reais do piloto São Francisco (JSON)](docs/resultados/metricas_piloto_sao_francisco.json)
- [Configuração de escopos, CRS e pesos do IECH](config/basins.yml)
- [Script reprodutível de gráficos](scripts/gerar_graficos.py)

---

## 🚧 Limitações e Próximos Passos

- **Demanda outorgada vs. hidrometrada:** o CNARH registra o teto legal autorizado/declarado, não a vazão medida em campo, e sofre variações de integração entre cadastros estaduais.
- **Escopo executado:** o pipeline completo foi rodado e validado na **Região Hidrográfica do São Francisco** (2017–2026); a expansão nacional (12 RHs + INMET 2000–2026) está codificada em `national_batch.py` e no Dagster, mas ainda não foi executada em disco local.
- **Anomalia climática no semiárido:** o `z_precip` atual usa Z-score gaussiano sobre 10 anos de histórico; em regiões semiáridas de chuva assimétrica, o próximo ciclo prevê ajuste de distribuição Gama (SPI clássico) sobre 26+ anos (2000–2026) e acoplamento de grade de satélite/reanálise.

---

**Samuel** · Projeto de portfólio técnico e estudo em engenharia de dados geoespaciais, hidrologia computacional e lakehouse local-first. Dados públicos: **ANA / SNIRH** (CNARH, BHO 2017 5K, Disponibilidade Q95%, PNSH/ISH) e **INMET**; grade espacial **Uber H3**.

🇧🇷 Português | [🇺🇸 English](README_EN.md)
