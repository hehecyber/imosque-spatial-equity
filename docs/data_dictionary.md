# Data dictionary

All tables are Parquet under `data/lake/` (git-ignored). Public artefacts in `out/` hold only aggregates per H3 cell, hashed mosque ids, and no cell with fewer than 100 residents.

## gold/dim_mosque (grain: mosque_id; partition: province_p, regency_p; sorted by h3_index)

| Column | Type | Description |
|---|---|---|
| mosque_id | string | Key shared with iMosque. OSM stand-in: `OSM_<n/w/r><osm id>` |
| name | string | Name as mapped |
| kind | string | `masjid` (holds Friday prayer) or `musholla` (name pattern) |
| lat, lon | double | WGS84; representative point for building polygons |
| h3_index, h3_r8, h3_prefix | string | H3 res 9, res 8 and res 3 cell |
| province, regency | string | geoBoundaries ADM1 / ADM2 (point in polygon, nearest as fallback) |
| area_m2 | double | Footprint area of the mapped polygon (20 to 50,000 m2) |
| capacity_est | double | OSM `capacity` tag, else area x 0.75 / 0.8 m2, else median of the same kind; clipped 30 to 10,000 |
| capacity_effective | double | capacity_est x 0.8 (utilisation) |
| capacity_source | string | `tag`, `footprint`, `kind_median` |
| confidence | double | 0.9 / 0.6 / 0.3 by capacity_source |
| facilities | string | OSM tags present: wheelchair, toilets, parking, drinking_water |
| study | boolean | Inside the Jabodetabek study box |

Cleaning: coordinates outside Indonesia dropped; duplicate OSM records (closed way exported twice) collapsed by mosque_id; points closer than 50 m merged, keeping the better capacity source (light dedup, not entity resolution).

## gold/fact_demand_hex (grain: h3_index x res; partition: res, province_p, regency_p)

| Column | Description |
|---|---|
| population | WorldPop 2020 constrained 100 m, summed per cell |
| pop_kontur | Kontur Population (res 9 only), cross-check |
| muslim_population | population x provincial Muslim share (DKI 83.86%, Banten 94.8%, Jawa Barat 97.31%) |
| daytime_population | sum of assumed people per POI (config.DAYTIME_PER_POI) |
| poi_office, poi_industrial, poi_education, poi_station, poi_bus_station, poi_mall | POI counts |
| poi_weight | weighted POI count used by the economic-activity criterion |
| demand_resident | muslim_population x 0.5 (male) x 0.76 (age >= 15) x attendance |
| demand_daytime | daytime_population x Muslim share x 0.5 x attendance |
| demand_index | Friday demand = demand_resident + demand_daytime |

## gold/fact_access_hex (grain: h3_index x scenario; partition: res, radius_m, supply_p, province_p)

| Column | Description |
|---|---|
| A | Accessibility Score: Gaussian 2SFCA, seats per attendee |
| FOI | Friday Overflow Index: demand reaching the cell's mosques / their effective capacity |
| n_mosque, nearest_m | masjid within r, distance to the nearest |
| no_supply | no masjid within r |
| desert_flag | nearest > 500 m AND (FOI >= 1.2 OR no_supply) AND A in the bottom population-weighted quartile |
| status | desert / overflow (FOI > 1) / ok |

## gold/mosque_load (grain: mosque_id x scenario)
capacity_effective, demand_reach, gdemand (kernel-weighted), R (2SFCA supply ratio), load_ratio = demand_reach / capacity_effective.

## gold/mart_site_recommendation (grain: scenario_id x rank; partition: scenario_id)

| Column | Description |
|---|---|
| scenario_id | `new_mclp_mcda`, `new_mcda_only`, `expand_overloaded` |
| h3_index | candidate cell (hashed mosque id for expansion rows) |
| mcda_score | AHP-weighted sum of the four normalised criteria |
| est_new_worshippers | marginal desert demand covered, capped at the new capacity (1,000) or expansion (500) |
| desert_demand_covered, desert_pop_covered | marginal coverage in greedy order |
| reason_codes | DESERT_GAP, HIGH_UNMET, NEAR_ACTIVITY, LOW_ACCESS (criterion in the top quartile), LOAD_RATIO_x |
