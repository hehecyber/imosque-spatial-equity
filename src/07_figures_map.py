"""Step 7 - Figures and the interactive Prayer Desert / Wakaf Priority map.

Public artefacts only: cells with population < SUPPRESS_POP are dropped, the map
is aggregated to H3 res 8, and mosque ids are hashed.
"""
import json, os, sys
import numpy as np, pandas as pd, h3
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt
sys.path.insert(0, os.path.dirname(__file__))
from config import *

plt.rcParams.update({"font.size": 8, "figure.dpi": 200})
J = lambda f: json.load(open(f"{OUT}/{f}"))
acc = pd.read_parquet(f"{LAKE}/gold/fact_access_hex")
acc["res"] = acc["res"].astype(int); acc["radius_m"] = acc["radius_m"].astype(int)
main = acc[(acc.res == H3_MAIN) & (acc.radius_m == R_MAIN) & (acc.supply == "masjid")]
mos = pd.read_parquet(f"{LAKE}/gold/dim_mosque")
mos = mos[mos.study & (mos.kind == "masjid")]
top = pd.read_csv(f"{OUT}/04_top25_sites.csv")
exp = pd.read_csv(f"{OUT}/04_top25_expansion.csv")
L3, L4, L5, L6 = J("03_access_log.json"), J("04_site_log.json"), J("05_validation_log.json"), J("06_benchmark.json")
COL = {"ok": "#b0bec5", "overflow": "#e59866", "desert": "#b03a2e"}

# fig1 status map
fig, ax = plt.subplots(figsize=(4.6, 3.9))
for s in ("ok", "overflow", "desert"):
    d = main[main.status == s]
    ax.scatter(d.lon, d.lat, s=0.5, c=COL[s], linewidths=0, rasterized=True)
ax.scatter(mos.lon, mos.lat, s=0.2, c="#1b4f72", linewidths=0, rasterized=True)
ax.scatter(top.lon, top.lat, s=30, marker="*", c="#27ae60", edgecolors="k", linewidths=0.4)
from matplotlib.lines import Line2D
h = [Line2D([], [], marker="s", ls="", color=COL[s], label=s) for s in ("desert", "overflow", "ok")]
h += [Line2D([], [], marker=".", ls="", color="#1b4f72", label="masjid (OSM)"),
      Line2D([], [], marker="*", ls="", color="#27ae60", mec="k", ms=8, label="Top-25 waqf site")]
ax.legend(handles=h, fontsize=6, loc="lower left", framealpha=0.9)
ax.set_xlabel("longitude"); ax.set_ylabel("latitude")
fig.tight_layout(); fig.savefig(f"{OUT}/fig1_map_status.png"); plt.close(fig)

# fig2 tornado: desert population share under each variation
sens = L5["sensitivity_desert_pop_share"]; b0 = L5["base_desert_pop_share"]
pairs = [("Radius 500 / 750 m", "radius_500", "radius_750"), ("H3 res 8", "h3_res8", "h3_res8"),
         ("No masjid within 300 / 750 m", "near_300m", "near_750m"),
         ("Access quantile 0.20 / 0.30", "access_quantile_0.20", "access_quantile_0.30"),
         ("Capacity x0.8 / x1.2", "capacity_x0.8", "capacity_x1.2"),
         ("FOI threshold 1.0 / 1.5", "foi_threshold_1.0", "foi_threshold_1.5"),
         ("No daytime demand", "no_daytime_demand", "no_daytime_demand"),
         ("Attendance 0.8", "attendance_0.8", "attendance_0.8")]
pairs = [p for p in pairs if p[1] in sens and p[2] in sens]
span = lambda p: (min(sens[p[1]] - b0, sens[p[2]] - b0, 0), max(sens[p[1]] - b0, sens[p[2]] - b0, 0))
pairs.sort(key=lambda p: -(span(p)[1] - span(p)[0]))
fig, ax = plt.subplots(figsize=(3.5, 2.5))
for k, p in enumerate(pairs):
    lo, hi = span(p)
    ax.barh(k, max(hi - lo, 0.002), left=lo if hi > lo else -0.001, color="#0b6e4f")
ax.axvline(0, c="k", lw=0.6)
ax.set_yticks(range(len(pairs))); ax.set_yticklabels([p[0] for p in pairs], fontsize=6.5)
lo_all = min(span(p)[0] for p in pairs); hi_all = max(span(p)[1] for p in pairs)
pad = 0.08 * (hi_all - lo_all)
ax.set_xlim(lo_all - pad, hi_all + pad)
ax.set_xlabel(f"change in desert share, pts (base {b0*100:.1f}%)", fontsize=7)
ax.xaxis.set_major_formatter(plt.FuncFormatter(lambda v, _: f"{v*100:+.0f}"))
ax.invert_yaxis(); fig.tight_layout(); fig.savefig(f"{OUT}/fig2_tornado.png"); plt.close(fig)

# fig3 methods
names = [("mclp_mcda", "MCLP + MCDA"), ("mclp_plain", "MCLP"), ("mcda_only", "MCDA only"),
         ("random_mean20", "Random"), ("top_population", "Top population")]
fig, ax = plt.subplots(figsize=(3.5, 2.3))
xs = np.arange(len(TOP_N)); wd = 0.16
for i, (k, nm) in enumerate(names):
    ax.bar(xs + i * wd, [L4["methods"][f"N{n}"][k]["desert_demand_covered"] / 1000 for n in TOP_N], wd, label=nm)
ax.set_xticks(xs + 2 * wd); ax.set_xticklabels([f"N={n}" for n in TOP_N])
ax.set_ylabel("desert Friday demand covered (k)"); ax.legend(fontsize=5.5)
fig.tight_layout(); fig.savefig(f"{OUT}/fig3_methods.png"); plt.close(fig)

# fig4 storage and pruning at x50
st = pd.DataFrame(L6["storage"]); s50 = st[st.replication == st.replication.max()]
order = ["csv", "parquet_snappy", "parquet_zstd", "parquet_province", "parquet_h3r5"]
lab = ["CSV", "Parquet\nSnappy", "Parquet\nZstd", "Parquet\nprovince", "Parquet\nH3 r5"]
s50 = s50.set_index("format").loc[order]
fig, axs = plt.subplots(1, 2, figsize=(7, 2.3))
axs[0].bar(lab, s50.bytes / 1e6, color="#7f8c8d"); axs[0].set_ylabel("MB")
w = 0.27; x = np.arange(len(order))
for i, (q, nm) in enumerate([("q1_agg_province_s", "Q1 per province"), ("q2_one_province_s", "Q2 one province"),
                            ("q3_lookup20_s", "Q3 lookup 20")]):
    axs[1].bar(x + (i - 1) * w, s50[q], w, label=nm)
axs[1].set_xticks(x); axs[1].set_xticklabels(lab); axs[1].set_yscale("log"); axs[1].set_ylabel("seconds (log)")
axs[1].legend(fontsize=6)
for a in axs: a.tick_params(axis="x", labelsize=6)
fig.tight_layout(); fig.savefig(f"{OUT}/fig4_storage.png"); plt.close(fig)

# fig5 join + pipeline scaling
j = pd.DataFrame(L6["join"]); pl = pd.DataFrame(L6["pipeline"])
fig, axs = plt.subplots(1, 2, figsize=(7, 2.3))
axs[0].plot(j.mosques, j.naive_s, "o-", c="#7f8c8d", label="naive cross join")
axs[0].plot(j.mosques, j.h3_kring_s, "s-", c="#0b6e4f", label="H3 k-ring join")
axs[0].set_xlabel("mosques"); axs[0].set_ylabel("seconds"); axs[0].legend(fontsize=6); axs[0].grid(alpha=.3)
axs[1].barh([f"{r.masjid:,} masjid\n{r.cells:,} cells (r{r.res})" for r in pl.itertuples()], pl.seconds, color="#0b6e4f")
axs[1].set_xlabel("seconds (graph + 2SFCA)"); axs[1].tick_params(axis="y", labelsize=6)
fig.tight_layout(); fig.savefig(f"{OUT}/fig5_join_scaling.png"); plt.close(fig)

# fig6 planted-desert PR curve + recall@K
pc = L5["planted_pr_curve_run0"]; rec = L5["planted_recommender"]
fig, axs = plt.subplots(1, 2, figsize=(7, 2.3))
axs[0].plot(pc["recall"], pc["precision"], c="#b03a2e")
d = L5["planted_detection"]
axs[0].set_title(f"PR-AUC {d['pr_auc']:.2f}, F1 {d['f1']:.2f}", fontsize=7)
axs[0].set_xlabel("recall"); axs[0].set_ylabel("precision"); axs[0].grid(alpha=.3)
ms = [("mclp_mcda", "MCLP+MCDA"), ("mclp_plain", "MCLP"), ("mcda_only", "MCDA"), ("top_population", "Top pop."), ("random", "Random")]
for i, K in enumerate((10, 25, 50)):
    axs[1].bar(np.arange(len(ms)) + (i - 1) * 0.27, [rec[m][f"recall@{K}"] for m, _ in ms], 0.27, label=f"recall@{K}")
axs[1].set_xticks(range(len(ms))); axs[1].set_xticklabels([n for _, n in ms], fontsize=6)
axs[1].set_ylabel("planted zones found"); axs[1].legend(fontsize=6)
fig.tight_layout(); fig.savefig(f"{OUT}/fig6_planted.png"); plt.close(fig)

# fig7 Gini before / after
eq = L4["equity_after_25"]
lab = ["Before", "MCLP+MCDA", "MCLP", "MCDA only", "Top pop.", "Expand 25"]
val = [L4["gini_before"]] + [eq[k]["gini"] for k in ("mclp_mcda", "mclp_plain", "mcda_only", "top_population", "expansion_top25")]
fig, ax = plt.subplots(figsize=(3.5, 2.2))
ax.bar(lab, val, color=["#7f8c8d"] + ["#0b6e4f"] * 4 + ["#c9a227"])
ax.set_ylim(min(val) * 0.98, max(val) * 1.01); ax.set_ylabel("Gini of Accessibility Score")
ax.tick_params(axis="x", labelsize=6, rotation=20)
fig.tight_layout(); fig.savefig(f"{OUT}/fig7_gini.png"); plt.close(fig)

# interactive map
try:
    import folium
    g = main.copy()
    g["h8"] = [h3.cell_to_parent(c, H3_COARSE) for c in g.h3_index]
    g["pd"] = np.where(g.status == "desert", g.population, 0)
    g["po"] = np.where(g.status == "overflow", g.population, 0)
    agg = g.groupby("h8").agg(pop=("population", "sum"), demand=("demand_index", "sum"),
                             pd_=("pd", "sum"), po=("po", "sum"), foi=("FOI", "median")).reset_index()
    agg = agg[agg["pop"] >= SUPPRESS_POP]
    agg["desert"] = agg.pd_ / agg["pop"]; agg["over"] = agg.po / agg["pop"]
    fm = folium.Map(location=[-6.35, 106.85], zoom_start=10, tiles="OpenStreetMap")
    fg1 = folium.FeatureGroup("Prayer desert").add_to(fm)
    fg2 = folium.FeatureGroup("Overflow (FOI > 1)", show=False).add_to(fm)
    for _, r in agg.iterrows():
        poly = [list(p) for p in h3.cell_to_boundary(r.h8)]
        tip = (f"penduduk {r['pop']:,.0f} · permintaan Jumat {r.demand:,.0f} · "
               f"desert {r.desert*100:.0f}% · FOI median {r.foi if r.foi == r.foi else float('nan'):.1f}")
        if r.desert > 0.5:
            folium.Polygon(poly, color="#b03a2e", weight=0, fill=True, fill_opacity=0.5, tooltip=tip).add_to(fg1)
        elif r.over > 0.5:
            folium.Polygon(poly, color="#e59866", weight=0, fill=True, fill_opacity=0.35, tooltip=tip).add_to(fg2)
    fg3 = folium.FeatureGroup("Top-25 lokasi wakaf baru").add_to(fm)
    for _, r in top.iterrows():
        folium.Marker([r.lat, r.lon], icon=folium.Icon(color="green", icon="star"),
                      tooltip=(f"#{r['rank']} {r.nearest_place} ({r.regency}): menjangkau "
                               f"{r.desert_pop_covered:,.0f} penduduk desert, ±{r.est_new_worshippers:,.0f} "
                               f"jamaah baru · {r.reason_codes}")).add_to(fg3)
    fg4 = folium.FeatureGroup("Top-25 ekspansi masjid", show=False).add_to(fm)
    for _, r in exp.iterrows():
        folium.CircleMarker([r.lat, r.lon], radius=6, color="#c9a227", fill=True,
                            tooltip=f"ekspansi #{r['rank']} ({r.regency}): +{r.est_new_worshippers:,.0f} jamaah · {r.reason_codes}").add_to(fg4)
    folium.LayerControl().add_to(fm)
    fm.save(f"{OUT}/map_prayer_deserts.html")
except Exception as ex:
    print("map skipped:", ex)
print("figures done")
