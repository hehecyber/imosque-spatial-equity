"""Step 5 - Validation and sensitivity (no ground truth exists for prayer deserts).

1. Planted-desert simulation: around PLANT_ZONES well-served centres remove every
   masjid within PLANT_RADIUS_M + DESERT_NEAR_M, so that every cell within
   PLANT_RADIUS_M of a centre truly has no masjid within walking distance
   (positives). Cells between PLANT_RADIUS_M and PLANT_RADIUS_M + 2*DESERT_NEAR_M
   also lost access but are not labelled, so they are left out of scoring
   (buffer); the universe is the remaining cells that were not deserts before.
   Precision, recall, F1 and PR-AUC of the continuous desert score.
2. Recommender on the planted world: existing deserts are treated as known, so the
   sites are chosen on the desert demand the simulation created. recall@K and
   NDCG@K (a zone is found when a site lies within 1 km of its centre; relevance =
   desert demand created in the zone).
3. Robustness: masjid coordinate noise (sigma 50/100 m) and capacity noise (x U[0.8, 1.2]).
4. Sensitivity (tornado): radius, H3 resolution, capacity +-20%, FOI threshold,
   daytime demand, attendance; Top-25 stability under alternative AHP weights.
Output: OUT/05_validation_log.json
"""
import json, os, sys, time
import numpy as np
import pandas as pd
sys.path.insert(0, os.path.dirname(__file__))
from config import *
from sparkutil import spark_session
import equity_lib as L
from sklearn.metrics import average_precision_score, precision_recall_curve

def load(spark, res):
    import importlib
    s4 = importlib.import_module("04_site_selection")
    return s4.load_inputs(spark, res=res)

def flags(cells, mos, r=R_MAIN, **kw):
    a = dict(foi_thr=FOI_THRESHOLD, near_m=DESERT_NEAR_M, q=ACCESS_QUANTILE); a.update(kw)
    return L.access(cells, mos, r, **a)

def pop_share(cells, d):
    return float(cells.population.values[d].sum() / cells.population.sum())

def plant(cells, mos, base, rng):
    """Pick zone centres among well-served populated cells, >= 3 km apart."""
    ok = np.where((~base["desert"]) & (base["nearest"] <= 300) & (cells.population.values >= 500))[0]
    rng.shuffle(ok)
    centres = []
    for k in ok:
        if all(L.haversine(cells.lat.values[k], cells.lon.values[k], cells.lat.values[c], cells.lon.values[c]) >= 3000
               for c in centres):
            centres.append(k)
        if len(centres) == PLANT_ZONES:
            break
    centres = np.array(centres)
    clat, clon = cells.lat.values[centres], cells.lon.values[centres]
    mi, _, _ = L.pairs_within(mos.lat.values, mos.lon.values, clat, clon, PLANT_RADIUS_M + DESERT_NEAR_M)
    ci, zj, _ = L.pairs_within(cells.lat.values, cells.lon.values, clat, clon, PLANT_RADIUS_M)
    zone = np.full(len(cells), -1); zone[ci] = zj
    bi, _, _ = L.pairs_within(cells.lat.values, cells.lon.values, clat, clon, PLANT_RADIUS_M + 2 * DESERT_NEAR_M)
    buffer = np.zeros(len(cells), bool); buffer[bi] = True; buffer[ci] = False
    return centres, np.unique(mi), zone, buffer

def ndcg_recall(site_lat, site_lon, centres_ll, rel, K):
    found, gains = set(), []
    for a, b in zip(site_lat[:K], site_lon[:K]):
        d = L.haversine(a, b, centres_ll[:, 0], centres_ll[:, 1])
        z = [k for k in np.where(d <= 1000)[0] if k not in found]
        if z:
            k = max(z, key=lambda q: rel[q]); found.add(k); gains.append(rel[k])
        else:
            gains.append(0.0)
    disc = 1 / np.log2(np.arange(2, K + 2))
    ideal = np.sort(rel)[::-1][:K]
    idcg = float(np.sum(ideal * disc[:len(ideal)]))
    return len(found) / len(rel), float(np.sum(np.array(gains) * disc[:len(gains)]) / idcg) if idcg else 0.0

if __name__ == "__main__":
    t0 = time.time()
    spark = spark_session("imosque-validation")
    rng = np.random.default_rng(SEED)
    cells, mos, _ = load(spark, H3_MAIN)
    base = flags(cells, mos)
    w_ahp, _ = L.ahp_weights(AHP_MATRIX)
    log = {"base_desert_pop_share": pop_share(cells, base["desert"])}

    # 1-2. planted deserts
    det, rec = [], {m: {K: [] for K in (10, 25, 50)} for m in ("mclp_mcda", "mclp_plain", "mcda_only", "top_population", "random")}
    pr_curve = None
    for run in range(PLANT_RUNS):
        centres, removed, zone, buffer = plant(cells, mos, base, rng)
        a = flags(cells, mos.drop(index=removed).reset_index(drop=True))
        univ = ~base["desert"] & ~buffer
        y = (zone >= 0)[univ]; pred = a["desert"][univ]; sc = a["score"][univ]
        tp = int((y & pred).sum()); fp = int((~y & pred).sum()); fn = int((y & ~pred).sum())
        p = tp / max(tp + fp, 1); r_ = tp / max(tp + fn, 1)
        det.append(dict(precision=p, recall=r_, f1=2 * p * r_ / max(p + r_, 1e-9),
                        pr_auc=float(average_precision_score(y, sc)), positives=int(y.sum()),
                        masjid_removed=int(len(removed)), buffer_cells=int(buffer.sum())))
        if run == 0:
            pp, rr, _ = precision_recall_curve(y, sc)
            idx = np.linspace(0, len(pp) - 1, 200).astype(int)
            pr_curve = {"precision": pp[idx].round(4).tolist(), "recall": rr[idx].round(4).tolist()}
        # recommender on the planted world
        value = np.where(a["desert"] & ~base["desert"], cells.demand.values, 0.0)
        Ball = L.coverage_matrix(cells.lat.values, cells.lon.values, cells, R_MAIN)
        cand = np.argsort(-(Ball @ value))[:N_CANDIDATES]
        B = Ball[cand]
        _, norm = L.criteria(B, cells, a)
        mcda = norm.values @ w_ahp
        newd = np.where(a["desert"] & ~base["desert"], cells.demand.values, 0.0)
        rel = np.array([newd[zone == z].sum() for z in range(len(centres))])
        cll = np.c_[cells.lat.values[centres], cells.lon.values[centres]]
        lists = {"mclp_mcda": L.greedy(B, value, 50, 1 + MCDA_BETA * mcda)[0],
                 "mclp_plain": L.greedy(B, value, 50)[0],
                 "mcda_only": L.spaced_top(mcda, cells.lat.values[cand], cells.lon.values[cand], 50),
                 "top_population": list(np.argsort(-cells.population.values[cand])[:50]),
                 "random": list(rng.choice(len(cand), 50, replace=False))}
        for m, pl in lists.items():
            s = cand[pl]
            for K in (10, 25, 50):
                rec[m][K].append(ndcg_recall(cells.lat.values[s], cells.lon.values[s], cll, rel, K))
    log["planted_detection"] = {k: float(np.mean([d[k] for d in det])) for k in det[0]}
    log["planted_detection_std"] = {k: float(np.std([d[k] for d in det])) for k in ("precision", "recall", "f1", "pr_auc")}
    log["planted_pr_curve_run0"] = pr_curve
    log["planted_recommender"] = {
        m: {**{f"recall@{K}": float(np.mean([x[0] for x in d[K]])) for K in d},
            **{f"ndcg@{K}": float(np.mean([x[1] for x in d[K]])) for K in d}} for m, d in rec.items()}

    # 3. robustness
    rob = {}
    def agree(d):
        tp = (d & base["desert"]).sum(); fp = (d & ~base["desert"]).sum(); fn = (~d & base["desert"]).sum()
        return float(2 * tp / max(2 * tp + fp + fn, 1))
    for sig in (50, 100):
        f1s, sh = [], []
        for _ in range(5):
            m2 = mos.copy()
            m2["lat"] += rng.normal(0, sig, len(m2)) / 110574
            m2["lon"] += rng.normal(0, sig, len(m2)) / (111320 * np.cos(np.radians(-6.4)))
            d = flags(cells, m2)["desert"]; f1s.append(agree(d)); sh.append(pop_share(cells, d))
        rob[f"coord_noise_{sig}m"] = {"f1_vs_base": float(np.mean(f1s)), "desert_pop_share": float(np.mean(sh))}
    f1s, sh = [], []
    for _ in range(5):
        m2 = mos.copy(); m2["cap"] *= rng.uniform(0.8, 1.2, len(m2))
        d = flags(cells, m2)["desert"]; f1s.append(agree(d)); sh.append(pop_share(cells, d))
    rob["capacity_noise_20pct"] = {"f1_vs_base": float(np.mean(f1s)), "desert_pop_share": float(np.mean(sh))}
    log["robustness"] = rob

    # 4. sensitivity (tornado on desert population share)
    sens = {}
    for r in RADII:
        sens[f"radius_{r}"] = pop_share(cells, flags(cells, mos, r=r)["desert"])
    c8, m8, _ = load(spark, H3_COARSE)
    sens["h3_res8"] = pop_share(c8, flags(c8, m8)["desert"])
    for f in (0.8, 1.2):
        m2 = mos.copy(); m2["cap"] *= f
        sens[f"capacity_x{f}"] = pop_share(cells, flags(cells, m2)["desert"])
    for t in (1.0, 1.5):
        sens[f"foi_threshold_{t}"] = pop_share(cells, flags(cells, mos, foi_thr=t)["desert"])
    for nm in (300, 750):
        sens[f"near_{nm}m"] = pop_share(cells, flags(cells, mos, near_m=nm)["desert"])
    for qq in (0.20, 0.30):
        sens[f"access_quantile_{qq:.2f}"] = pop_share(cells, flags(cells, mos, q=qq)["desert"])
    c2 = cells.copy(); c2["demand"] = c2["demand_resident"]
    sens["no_daytime_demand"] = pop_share(c2, flags(c2, mos)["desert"])
    c3 = cells.copy(); c3["demand"] *= 0.8
    sens["attendance_0.8"] = pop_share(c3, flags(c3, mos)["desert"])
    log["sensitivity_desert_pop_share"] = sens

    # Top-25 stability under alternative AHP weights / radii (share of base sites
    # with an alternative site within 1 km)
    value = np.where(base["desert"], cells.demand.values, 0.0)
    Ball = L.coverage_matrix(cells.lat.values, cells.lon.values, cells, R_MAIN)
    cand = np.argsort(-(Ball @ value))[:N_CANDIDATES]
    B = Ball[cand]
    _, norm = L.criteria(B, cells, base)
    def top(w):
        return cand[L.greedy(B, value, 25, 1 + MCDA_BETA * (norm.values @ w))[0]]
    ref = top(w_ahp)
    def stab(p):
        return float(np.mean([np.min(L.haversine(cells.lat.values[a], cells.lon.values[a],
                                                 cells.lat.values[p], cells.lon.values[p])) <= 1000 for a in ref]))
    alt = {"equal": np.ones(4) / 4}
    for k, c in enumerate(CRITERIA):
        w = w_ahp.copy(); w[k] *= 2; alt[f"double_{c}"] = w / w.sum()
    log["top25_stability_ahp"] = {k: stab(top(w)) for k, w in alt.items()}
    log["top25_stability_no_mcda"] = stab(cand[L.greedy(B, value, 25)[0]])
    log["seconds"] = round(time.time() - t0, 1)
    json.dump(log, open(f"{OUT}/05_validation_log.json", "w"), indent=2, default=float)
    print(json.dumps({k: v for k, v in log.items() if k != "planted_pr_curve_run0"}, indent=2, default=float))
