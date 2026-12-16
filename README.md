# iMosque Spatial Equity: Deteksi 'Prayer Deserts' & Rekomendasi Lokasi Wakaf Masjid Berbasis Lakehouse

Kelompok 4, Proyek UAS Artificial Intelligence for Big Data Analysis, Universitas Nusa Mandiri.
Hendra Hermansyah (Project Lead & System Integrator), Rakha Dwi Ramadhan (Big Data & Lakehouse Engineer), Rahmad Pribadi (Graph / Stream Core Architect), Ridho Robbi (AI & Algorithm Researcher).

The pipeline finds neighbourhoods where Friday-prayer capacity within walking distance is missing or overloaded ("prayer deserts") and recommends the Top-N sites for new waqf mosques or mosque expansions, with the estimated number of extra worshippers served.

Pillars used: (1) Apache Spark DataFrames + Parquet lakehouse, (2) Big Graphs (GraphFrames; Neo4j load script included). Stream processing is an optional Pekan 3 module and is not built.

## Architecture

```
bronze (raw)                  silver / gold (Parquet)                         analytics                          output
OSM .pbf (osmium)      ─┐     gold/dim_mosque       [province, regency]  ─┐   03 catchment graph (GraphFrames)  ─┐  Folium map
WorldPop 100 m .tif    ─┤     gold/fact_demand_hex  [res, province,      ├─►    Gaussian 2SFCA, FOI, desert    ├─► figures, CSV
Kontur H3 r8 .gpkg     ─┼──►                         regency]            │     CC, Label Propagation, PageRank│   gold/mart_site_
geoBoundaries ADM1/2   ─┘     silver/poi, places, kontur_r8_national     ─┘   04 MCDA (AHP) + MCLP greedy / ILP ─┘   recommendation
                              gold/fact_access_hex, gold/mosque_load          05 planted-desert validation, sensitivity
                                                                              06 benchmarks
```

| Step | Script | What it does |
|---|---|---|
| 1 | `src/01_ingest.py` | Downloads OSM Indonesia (Geofabrik, filtered with osmium), WorldPop 2020 100 m, Kontur population, geoBoundaries ADM1/ADM2 |
| 2 | `src/02_lakehouse.py` | Spark ETL: coordinate validation, dedup, capacity model, H3 r9/r8 indexing, province/regency join, demand per cell; Parquet partitioned by province/regency, sorted by `h3_index` |
| 3 | `src/03_graph_access.py` | H3 k-ring spatial join, Gaussian 2SFCA (Spark SQL and GraphFrames message passing), Friday Overflow Index, desert flag; connected components, Label Propagation, PageRank; Neo4j export |
| 4 | `src/04_site_selection.py` | MCDA with AHP weights, greedy MCLP (1-1/e), exact ILP (PuLP/CBC) on one regency, expansion scenario, Gini before/after |
| 5 | `src/05_validation.py` | Planted-desert simulation (precision, recall, F1, PR-AUC; recall@K, NDCG@K), noise robustness, sensitivity tornado |
| 6 | `src/06_benchmark.py` | CSV vs Parquet Snappy/Zstd vs partitioned Parquet, partition pruning, 5K vs national runtime with Spark stage metrics, naive vs H3 join |
| 7 | `src/07_figures_map.py` | Figures and the interactive map |

`src/equity_lib.py` holds an in-memory version of the access model used by steps 4-5 for repeated runs; step 4 checks it against the Spark tables.

## Definitions

- **Friday demand** per cell = WorldPop population x provincial Muslim share (DKI Jakarta 83.86%, Banten 94.8%, Jawa Barat 97.31%; Kemenag/Dukcapil via Databoks) x 0.5 (male) x 0.76 (age >= 15) x attendance, plus daytime population from POI.
- **capacity_effective** = capacity estimate x 0.8. Capacity estimate: OSM `capacity` tag, else footprint area x 0.75 / 0.8 m2 per worshipper, else median of the same kind.
- **Accessibility Score** A: Gaussian two-step floating catchment area, seats per attendee.
- **Friday Overflow Index** FOI: Friday demand reaching the cell's mosques divided by their effective capacity (FOI > 1 means overflow).
- **Prayer desert**: no masjid within 500 m AND (FOI >= 1.2 or no masjid within r) AND A in the bottom population-weighted quartile.

All assumptions are in `src/config.py` and are varied in `src/05_validation.py`. Table schemas: [docs/data_dictionary.md](docs/data_dictionary.md).

## Data and confidentiality

The iMosque dataset (50,000+ mosques, key `mosque_id`) had not been shared when this was built, so the pipeline uses OpenStreetMap places of worship with the same key. To switch, replace `mosque_rows()` in `src/02_lakehouse.py` with a reader that returns the same columns.

- `data/` is git-ignored. Never commit raw iMosque data.
- Public outputs in `out/` are aggregated per H3 cell, drop cells with fewer than 100 residents, and hash `mosque_id` (salt in `IMOSQUE_SALT`).

Sources: OpenStreetMap contributors (ODbL), WorldPop (CC BY 4.0), Kontur Population (CC BY 4.0), geoBoundaries (CC BY 4.0).

## Run

Open `notebooks/run_colab.ipynb` in Google Colab and choose **Runtime → Run all** (about one hour on the free tier). Results go to `/content/imosque/out` and are zipped to `imosque_out.zip`.

Locally (Java 17; Spark 3.5 fails on Java 21 with Arrow):

```bash
pip install -r requirements.txt
export IMOSQUE_BASE=$PWD
for s in 01_ingest 02_lakehouse 03_graph_access 04_site_selection 05_validation 06_benchmark 07_figures_map; do python src/$s.py; done
```

`python build_notebook.py` regenerates the notebook from `src/`. To load the graph into Neo4j, see `neo4j/load.cypher`.

## Dashboard demo (FastAPI + React)

Live: https://imosque-spatial-equity.vercel.app

`dashboard/` shows the pipeline results: prayer-desert map with the Top-25 waqf sites, method comparison, validation and benchmarks. It reads `dashboard/results/*.json`, so Spark is not needed. Requires Python 3.9+ and Node 22+.

```bash
python3 -m venv dashboard/.venv
dashboard/.venv/bin/pip install -r dashboard/requirements.txt
npm --prefix dashboard/web ci
npm --prefix dashboard/web run build
dashboard/.venv/bin/python -m uvicorn dashboard.api.main:app --port 8010
```

Open http://localhost:8010 (API docs at `/docs`). The map background needs internet access.

- After a new pipeline run: `dashboard/.venv/bin/python dashboard/build_results.py <path to out/>`
- Tests: `dashboard/.venv/bin/python -m pytest dashboard/api`
- Deploy to Vercel: run `vercel deploy --prod` inside `dashboard/` (settings in `dashboard/vercel.json`)
- Frontend development: `npm --prefix dashboard/web run dev`, with the API running on port 8010

## Results (Colab run, 15 December 2026)

Free Colab (2 vCPU, 12 GB RAM), PySpark 3.5.1 `local[*]`, GraphFrames 0.8.3. Greater Jakarta, H3 res 9, masjid only, r = 1 km unless noted.

| Result | Value |
|---|---|
| Masjid / places of worship in study area | 7,117 / 8,358 (national: 71,896) |
| Effective masjid seats vs Friday worshippers | 2.38 M vs 13.6 M |
| Population in prayer desert (500 m / 750 m / 1 km) | 40.7% / 26.8% / 24.8% |
| Population around overflowing mosques (FOI > 1) | 75.2% |
| 2SFCA Spark SQL vs GraphFrames messages, max diff | 1.8e-15 |
| Label Propagation zones, desert-majority (population) | 1,486 of 4,194 (8.0 M people) |
| Desert demand covered by 25 sites: MCLP+AHP / random / top population | 362,981 / 183,804 / 52,321 |
| Greedy vs exact ILP (Bogor, 1,388 candidates) | ratio 1.000 |
| Planted deserts: precision / recall / F1 | 0.98 / 0.71 / 0.82 |
| recall@25 of planted deserts: MCLP+AHP / random | 0.83 / 0.12 |
| National mosque table ×50: CSV vs Parquet snappy size, Q1 time | 508.5 vs 74.7 MB, 23.0 vs 0.55 s |
| Partition by H3 res 5 | 3,403 files, ~61× slower than plain Parquet |
| Graph + 2SFCA, Indonesia (60,565 masjid, 897,409 Kontur r8 cells) | 21.4 s |

The desert share is driven by the radius and the access quantile; capacity ±20%, FOI threshold, attendance and daytime demand change it by less than 0.1 point (see `05_validation_log.json`). OSM under-maps mosques in some industrial towns, so treat a site list as a short list for field checks.
