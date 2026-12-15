"""Step 4 - Multi-Criteria Site Selection + Location-Allocation (Top-N waqf sites).

Criteria per candidate site s (cells within r of s), min-max normalised:
  demand_gap         sum D_i * max(0, 1 - A_i)        unmet Friday demand
  new_worshippers    sum D_i over prayer-desert cells  potential new worshippers
  economic_activity  log(1 + POI weight)               offices, industry, campus, transit
  access_deficit     1 - pop-weighted min(A_i, 1)
AHP (Saaty pairwise matrix in config) gives the weights and a consistency ratio.

Methods compared for N = 10/25/50:
  mclp_mcda   greedy maximal covering of prayer-desert demand, gain x (1 + beta*MCDA)  (proposed)
  mclp_plain  same greedy without the MCDA weight
  mcda_only   N best MCDA scores, at least 1 km apart
  top_population, random (mean of 20 draws)
Greedy MCLP has the (1 - 1/e) guarantee; an exact ILP (PuLP + CBC) on one regency
measures the real gap. Equity: population-weighted Gini of A before/after the
Top-25 (new mosques of NEW_SITE_CAPACITY seats), and an expansion scenario
(+EXPANSION_SEATS seats at the most overloaded existing masjid).

Outputs: gold/mart_site_recommendation (partition scenario_id),
OUT/04_site_log.json, OUT/04_top25_sites.csv, OUT/04_top25_expansion.csv
"""
import hashlib, json, os, sys, time
import numpy as np
import pandas as pd
sys.path.insert(0, os.path.dirname(__file__))
from config import *
from sparkutil import spark_session
import equity_lib as L

def load_inputs(spark, res=H3_MAIN, r=R_MAIN):
    acc = (spark.read.parquet(f"{LAKE}/gold/fact_access_hex")
                .where(f"res={res} and radius_m={r} and supply_p='masjid'").toPandas())
    fact = (spark.read.parquet(f"{LAKE}/gold/fact_demand_hex").where(f"res={res} and population>0")
                 .select("h3_index", "poi_weight", "demand_resident", "demand_daytime", "daytime_population").toPandas())
    cells = acc.merge(fact, on="h3_index", how="left").fillna({"poi_weight": 0})
    cells = cells.rename(columns={"demand_index": "demand"}).reset_index(drop=True)
    mos = (spark.read.parquet(f"{LAKE}/gold/dim_mosque").where("study and kind='masjid'")
                .select("mosque_id", "lat", "lon", "capacity_effective", "regency").toPandas())
    mos = mos.rename(columns={"capacity_effective": "cap"})
    places = pd.read_parquet(f"{LAKE}/silver/places.parquet")
    return cells, mos, places

def hid(x):
    return hashlib.sha256((HASH_SALT + x).encode()).hexdigest()[:12]

def run_methods(B, cand, cells, acc, w_ahp, N, rng):
    c, norm = L.criteria(B, cells, acc)
    mcda = norm.values @ w_ahp
    value = np.where(acc["desert"], cells.demand.values, 0.0)
    lat, lon = cells.lat.values[cand], cells.lon.values[cand]
    out = {}
    out["mclp_mcda"], gains = L.greedy(B, value, N, weight=1 + MCDA_BETA * mcda)
    out["mclp_plain"], _ = L.greedy(B, value, N)
    out["mcda_only"] = L.spaced_top(mcda, lat, lon, N)
    out["top_population"] = list(np.argsort(-cells.population.values[cand])[:N])
    rnd = [rng.choice(len(cand), N, replace=False) for _ in range(20)]
    return out, rnd, value, c, mcda, gains

def ilp(B, value, N, time_limit=180):
    import pulp
    used = np.where(np.asarray(B.sum(axis=0)).ravel() > 0)[0]
    used = used[value[used] > 0]
    Bc = B[:, used].tocsc()
    prob = pulp.LpProblem("mclp", pulp.LpMaximize)
    x = [pulp.LpVariable(f"x{s}", cat="Binary") for s in range(B.shape[0])]
    y = [pulp.LpVariable(f"y{i}", lowBound=0, upBound=1) for i in range(len(used))]
    prob += pulp.lpSum(value[used[i]] * y[i] for i in range(len(used)))
    prob += pulp.lpSum(x) == N
    for i in range(len(used)):
        rows = Bc[:, i].indices
        prob += y[i] <= pulp.lpSum(x[s] for s in rows)
    st = prob.solve(pulp.PULP_CBC_CMD(msg=False, timeLimit=time_limit))
    picks = [s for s in range(B.shape[0]) if (x[s].value() or 0) > 0.5]
    return picks, pulp.LpStatus[st]

if __name__ == "__main__":
    t0 = time.time()
    spark = spark_session("imosque-site")
    rng = np.random.default_rng(SEED)
    cells, mos, places = load_inputs(spark)
    acc = L.access(cells, mos, R_MAIN, FOI_THRESHOLD, DESERT_NEAR_M, ACCESS_QUANTILE)
    w_ahp, cr = L.ahp_weights(AHP_MATRIX)
    log = {"ahp_weights": dict(zip(CRITERIA, np.round(w_ahp, 4))), "ahp_consistency_ratio": round(cr, 4),
           "spark_vs_numpy_max_abs_diff_A": float(np.max(np.abs(acc["A"] - cells["A"].values))),
           "spark_vs_numpy_desert_flag_agreement": float(np.mean(acc["desert"] == cells["desert_flag"].values))}
    value_all = np.where(acc["desert"], cells.demand.values, 0.0)
    B_all = L.coverage_matrix(cells.lat.values, cells.lon.values, cells, R_MAIN)
    reach_desert = B_all @ value_all
    cand = np.argsort(-reach_desert)[:N_CANDIDATES]
    B = B_all[cand]
    desert_pop = np.where(acc["desert"], cells.population.values, 0.0)
    log.update(desert_demand=float(value_all.sum()), desert_pop=float(desert_pop.sum()),
               total_demand=float(cells.demand.sum()), candidates=int(len(cand)))

    res, picks_main = {}, {}
    for N in TOP_N:
        out, rnd, value, c, mcda, gains = run_methods(B, cand, cells, acc, w_ahp, N, rng)
        row = {m: {"desert_demand_covered": L.covered(B, value, p),
                   "desert_pop_covered": L.covered(B, desert_pop, p)} for m, p in out.items()}
        row["random_mean20"] = {"desert_demand_covered": float(np.mean([L.covered(B, value, p) for p in rnd])),
                                "desert_pop_covered": float(np.mean([L.covered(B, desert_pop, p) for p in rnd]))}
        row["est_new_worshippers_capped"] = float(np.sum(np.minimum(gains, NEW_SITE_CAPACITY)))
        row["share_desert_demand_covered"] = row["mclp_mcda"]["desert_demand_covered"] / value_all.sum()
        res[f"N{N}"] = row
        picks_main[N] = out
    log["methods"] = res

    # exact ILP on the regency with the most desert demand (N = 10)
    reg = cells.assign(v=value_all).groupby("regency")["v"].sum().idxmax()
    inreg = np.where(cells.regency.values == reg)[0]
    cr_idx = [k for k, s in enumerate(cand) if cells.regency.values[s] == reg][:1500]
    Breg = B[cr_idx][:, inreg]
    vreg = value_all[inreg]
    t1 = time.time()
    gp, _ = L.greedy(Breg, vreg, 10)
    tg = time.time() - t1; t1 = time.time()
    ip, status = ilp(Breg, vreg, 10)
    log["ilp"] = {"regency": reg, "candidates": len(cr_idx), "demand_cells": int((vreg > 0).sum()),
                  "status": status, "greedy": L.covered(Breg, vreg, gp), "ilp": L.covered(Breg, vreg, ip),
                  "greedy_s": round(tg, 2), "ilp_s": round(time.time() - t1, 1)}
    log["ilp"]["ratio"] = log["ilp"]["greedy"] / max(log["ilp"]["ilp"], 1e-9)

    # equity: Gini of A before / after adding 25 sites or expanding 25 mosques
    pw = cells.population.values
    log["gini_before"] = L.gini(acc["A"], pw)
    log["cv_before"] = float(np.sqrt(np.cov(acc["A"], aweights=pw)) / np.average(acc["A"], weights=pw))
    eq = {}
    for m in ("mclp_mcda", "mclp_plain", "mcda_only", "top_population"):
        p = cand[picks_main[25][m]]
        new = pd.DataFrame({"lat": cells.lat.values[p], "lon": cells.lon.values[p], "cap": NEW_SITE_CAPACITY})
        a2 = L.access(cells, pd.concat([mos[["lat", "lon", "cap"]], new], ignore_index=True), R_MAIN)
        eq[m] = {"gini": L.gini(a2["A"], pw), "desert_pop_share": float(pw[a2["desert"]].sum() / pw.sum())}
    load = acc["demand_reach"] - mos.cap.values
    ex = np.argsort(-load)[:25]
    mos2 = mos.copy(); mos2.loc[ex, "cap"] += EXPANSION_SEATS
    a3 = L.access(cells, mos2[["lat", "lon", "cap"]], R_MAIN)
    eq["expansion_top25"] = {"gini": L.gini(a3["A"], pw), "desert_pop_share": float(pw[a3["desert"]].sum() / pw.sum()),
                             "est_added_worshippers": float(np.minimum(EXPANSION_SEATS, np.maximum(load[ex], 0)).sum())}
    log["equity_after_25"] = eq
    log["desert_pop_share_before"] = float(pw[acc["desert"]].sum() / pw.sum())

    # mart_site_recommendation + readable CSVs
    from scipy.spatial import cKDTree
    pt = cKDTree(L.xy(places.lat, places.lon))
    c, norm = L.criteria(B, cells, acc)
    mcda = norm.values @ w_ahp
    q75 = norm.quantile(0.75)
    rows = []
    for scen, plist in (("new_mclp_mcda", picks_main[50]["mclp_mcda"]), ("new_mcda_only", picks_main[50]["mcda_only"])):
        left = value_all.copy()
        for rank, k in enumerate(plist, 1):
            s = cand[k]
            cov = B[k].indices
            gain = float(left[cov].sum()); left[cov] = 0
            codes = [n for n, col in (("DESERT_GAP", "new_worshippers"), ("HIGH_UNMET", "demand_gap"),
                                      ("NEAR_ACTIVITY", "economic_activity"), ("LOW_ACCESS", "access_deficit"))
                     if norm.iloc[k][col] >= q75[col]]
            _, pi = pt.query(L.xy([cells.lat.values[s]], [cells.lon.values[s]]))
            rows.append(dict(scenario_id=scen, rank=rank, h3_index=cells.h3_index.values[s],
                             lat=round(cells.lat.values[s], 5), lon=round(cells.lon.values[s], 5),
                             regency=cells.regency.values[s], nearest_place=places.name.values[pi[0]],
                             status=cells.status.values[s], mcda_score=round(float(mcda[k]), 4),
                             est_new_worshippers=round(min(gain, NEW_SITE_CAPACITY)),
                             desert_demand_covered=round(gain),
                             desert_pop_covered=round(float(desert_pop[cov].sum())),
                             reason_codes=";".join(codes)))
    for rank, j in enumerate(ex, 1):
        _, pi = pt.query(L.xy([mos.lat.values[j]], [mos.lon.values[j]]))
        rows.append(dict(scenario_id="expand_overloaded", rank=rank, h3_index=hid(mos.mosque_id.values[j]),
                         lat=round(mos.lat.values[j], 3), lon=round(mos.lon.values[j], 3),
                         regency=mos.regency.values[j], nearest_place=places.name.values[pi[0]],
                         status="overflow", mcda_score=None,
                         est_new_worshippers=round(float(min(EXPANSION_SEATS, max(load[j], 0)))),
                         desert_demand_covered=None, desert_pop_covered=None,
                         reason_codes=f"LOAD_RATIO_{acc['demand_reach'][j] / mos.cap.values[j]:.1f}"))
    mart = pd.DataFrame(rows)
    spark.createDataFrame(mart.astype({"mcda_score": float, "desert_demand_covered": float,
                                       "desert_pop_covered": float}))\
         .write.mode("overwrite").partitionBy("scenario_id").parquet(f"{LAKE}/gold/mart_site_recommendation")
    mart[mart.scenario_id == "new_mclp_mcda"].head(25).to_csv(f"{OUT}/04_top25_sites.csv", index=False)
    mart[mart.scenario_id == "expand_overloaded"].to_csv(f"{OUT}/04_top25_expansion.csv", index=False)
    log["seconds"] = round(time.time() - t0, 1)
    json.dump(log, open(f"{OUT}/04_site_log.json", "w"), indent=2, default=float)
    print(json.dumps(log, indent=2, default=float))
