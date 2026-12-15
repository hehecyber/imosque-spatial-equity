"""In-memory versions of the access model and the site-selection algorithms.

Spark (03_graph_access.py) produces the official gold tables. The validation and
sensitivity runs need the same model hundreds of times on the study area, which
fits in memory, so this module re-implements the formulas with numpy/scipy.
05_validation.py checks that both give the same Accessibility Score.
"""
import numpy as np
import pandas as pd
from scipy import sparse
from scipy.spatial import cKDTree

LAT0 = np.radians(-6.4)
E05 = np.exp(-0.5)

def xy(lat, lon):
    return np.c_[np.asarray(lon) * 111320 * np.cos(LAT0), np.asarray(lat) * 110574]

def haversine(lat1, lon1, lat2, lon2):
    p1, p2 = np.radians(lat1), np.radians(lat2)
    a = (np.sin((p2 - p1) / 2) ** 2
         + np.cos(p1) * np.cos(p2) * np.sin(np.radians(lon2 - lon1) / 2) ** 2)
    return 2 * 6371000.0 * np.arcsin(np.sqrt(a))

def pairs_within(lat_a, lon_a, lat_b, lon_b, r):
    """Index pairs (i in a, j in b) with haversine distance <= r."""
    ta, tb = cKDTree(xy(lat_a, lon_a)), cKDTree(xy(lat_b, lon_b))
    m = ta.sparse_distance_matrix(tb, r * 1.02, output_type="coo_matrix")
    i, j = m.row, m.col
    d = haversine(np.asarray(lat_a)[i], np.asarray(lon_a)[i], np.asarray(lat_b)[j], np.asarray(lon_b)[j])
    k = d <= r
    return i[k], j[k], d[k]

def gauss(d, r):
    return (np.exp(-(d * d) / (2.0 * r * r)) - E05) / (1 - E05)

def popw_quantile(values, weights, q):
    o = np.argsort(values)
    cum = np.cumsum(weights[o]) / weights.sum()
    return float(values[o][np.searchsorted(cum, q)])

def access(cells, mos, r, foi_thr=1.2, near_m=500, q=0.25, pairs=None):
    """cells: DataFrame lat, lon, population, demand; mos: lat, lon, cap.
    Returns dict of arrays per cell plus mosque load."""
    if pairs is None:
        pairs = pairs_within(cells.lat.values, cells.lon.values, mos.lat.values, mos.lon.values, r)
    i, j, d = pairs
    nc, nm = len(cells), len(mos)
    D = cells.demand.values.astype(float)
    cap = mos.cap.values.astype(float)
    g = gauss(d, r)
    G = sparse.csr_matrix((g, (i, j)), shape=(nc, nm))
    Bm = sparse.csr_matrix((np.ones_like(d), (i, j)), shape=(nc, nm))
    gd = G.T @ D
    R = np.divide(cap, gd, out=np.zeros(nm), where=gd > 0)
    A = G @ R
    dreach = Bm.T @ D
    num, den = Bm @ dreach, Bm @ cap
    n_m = np.asarray(Bm.sum(axis=1)).ravel()
    FOI = np.divide(num, den, out=np.full(nc, np.nan), where=den > 0)
    nearest = np.full(nc, np.inf)
    np.minimum.at(nearest, i, d)
    qa = popw_quantile(A, cells.population.values.astype(float), q)
    no_sup = n_m == 0
    desert = (nearest > near_m) & (no_sup | (np.nan_to_num(FOI, nan=0) >= foi_thr)) & (A <= qa)
    # continuous desert score in [0, 1] for PR curves
    pw = cells.population.values.astype(float)
    o = np.argsort(A); rank = np.empty(nc); rank[o] = np.cumsum(pw[o]) / pw.sum()
    score = (np.minimum(nearest / 1000, 1) + np.where(no_sup, 1, np.minimum(np.nan_to_num(FOI) / 2, 1))
             + (1 - rank)) / 3
    return dict(A=A, FOI=FOI, n_mosque=n_m, nearest=nearest, no_supply=no_sup, desert=desert,
                score=score, q=qa, R=R, demand_reach=dreach)

def gini(x, w):
    """Population-weighted Gini coefficient."""
    o = np.argsort(x); x, w = np.asarray(x, float)[o], np.asarray(w, float)[o]
    w = w / w.sum()
    tot = np.sum(x * w)
    if tot == 0:
        return 0.0
    S = np.cumsum(x * w) / tot
    return float(1 - np.sum(w * (S + np.r_[0, S[:-1]])))

def ahp_weights(M):
    M = np.asarray(M, float)
    vals, vecs = np.linalg.eig(M)
    k = int(np.argmax(vals.real))
    w = np.abs(vecs[:, k].real); w /= w.sum()
    n = len(M); ci = (vals[k].real - n) / (n - 1)
    ri = {3: 0.58, 4: 0.90, 5: 1.12}[n]
    return w, float(ci / ri)

def coverage_matrix(cand_lat, cand_lon, cells, r):
    i, j, _ = pairs_within(cand_lat, cand_lon, cells.lat.values, cells.lon.values, r)
    return sparse.csr_matrix((np.ones_like(i, dtype=float), (i, j)), shape=(len(cand_lat), len(cells)))

def criteria(B, cells, acc):
    D = cells.demand.values; pop = cells.population.values
    desertD = np.where(acc["desert"], D, 0.0)
    c = pd.DataFrame({
        "demand_gap": B @ (D * np.clip(1 - acc["A"], 0, 1)),
        "new_worshippers": B @ desertD,
        "economic_activity": np.log1p(B @ cells.poi_weight.values),
        "access_deficit": 1 - np.divide(B @ (pop * np.minimum(acc["A"], 1)), B @ pop,
                                        out=np.ones(B.shape[0]), where=(B @ pop) > 0),
    })
    norm = (c - c.min()) / (c.max() - c.min()).replace(0, 1)
    return c, norm

def greedy(B, value, N, weight=None):
    """Max-coverage greedy: picks rows of B (candidates) covering most value."""
    left = value.astype(float).copy()
    w = np.ones(B.shape[0]) if weight is None else weight
    picks, gains = [], []
    taken = np.zeros(B.shape[0], bool)
    for _ in range(N):
        g = (B @ left) * w
        g[taken] = -1
        b = int(np.argmax(g))
        cells = B[b].indices
        gains.append(float(left[cells].sum())); left[cells] = 0
        picks.append(b); taken[b] = True
    return picks, gains

def covered(B, value, picks):
    if len(picks) == 0:
        return 0.0
    hit = np.asarray(B[picks].sum(axis=0) > 0).ravel()
    return float(value[hit].sum())

def spaced_top(score, lat, lon, N, min_m=1000):
    out = []
    for k in np.argsort(-score):
        if all(haversine(lat[k], lon[k], lat[o], lon[o]) >= min_m for o in out):
            out.append(int(k))
        if len(out) == N:
            break
    return out
