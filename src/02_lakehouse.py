"""Step 2 - Geospatial Data Lakehouse (Spark DataFrames + Parquet + H3).

bronze (raw PBF/TIF/GPKG/GeoJSON)  ->  silver (clean, typed)  ->  gold (analysis-ready)

Tables (LAKE):
  silver/poi, silver/places                 cleaned OSM layers
  silver/kontur_r8_national                 national H3 r8 grid (scalability run)
  gold/dim_mosque        grain mosque_id    partition province, regency
  gold/fact_demand_hex   grain h3_index     partition res, province, regency
Rows inside each file are sorted by h3_index (h3_prefix = res-3 parent), so a
lookup by cell touches few row groups. The first version partitioned by H3
res-5 and produced thousands of tiny files; see 06_benchmark.py.
"""
import json, math, os, re, sqlite3, sys, time
import numpy as np
import pandas as pd
import h3
sys.path.insert(0, os.path.dirname(__file__))
from config import *
from sparkutil import spark_session

MUSHOLLA = re.compile(r"mus[h]?[oa]ll?a|langgar|surau|mesjid kecil", re.I)

def features(name):
    """Read an osmium GeoJSON-sequence file -> (props, lat, lon, area_m2)."""
    from shapely.geometry import shape
    with open(f"{RAW}/{name}.geojsonseq") as f:
        for line in f:
            line = line.strip().lstrip("\x1e")
            if not line:
                continue
            ft = json.loads(line)
            try:
                g = shape(ft["geometry"])
            except Exception:
                continue
            c = g.representative_point() if g.geom_type.endswith("Polygon") else g.centroid
            lat, lon = c.y, c.x
            area = None
            if g.geom_type.endswith("Polygon"):
                area = g.area * (111320 * math.cos(math.radians(lat))) * 110540
            yield ft.get("properties", {}), lat, lon, area

def in_bbox(lat, lon, bb):
    s, w, n, e = bb
    return s <= lat <= n and w <= lon <= e

def province_key(name):
    n = (name or "").lower()
    if "jakarta" in n: return "DKI Jakarta"
    if "banten" in n: return "Banten"
    if "jawa barat" in n or "west java" in n: return "Jawa Barat"
    return name or "unknown"

def slug(s):
    return re.sub(r"[^a-z0-9]+", "_", (s or "unknown").lower()).strip("_")

_POLY = {}
def admin_join(df, lat="lat", lon="lon"):
    """Point-in-polygon province (ADM1) and regency (ADM2), nearest as fallback."""
    import geopandas as gpd
    pts = gpd.GeoDataFrame(index=df.index, geometry=gpd.points_from_xy(df[lon], df[lat]), crs=4326)
    out = {}
    for lvl, col in (("ADM1", "province"), ("ADM2", "regency")):
        if lvl not in _POLY:
            _POLY[lvl] = gpd.read_file(f"{RAW}/gb_IDN_{lvl}.geojson")[["shapeName", "geometry"]]
        poly = _POLY[lvl]
        j = gpd.sjoin(pts, poly, how="left", predicate="within")
        j = j[~j.index.duplicated()]
        miss = j["shapeName"].isna()
        if miss.any():
            nn = gpd.sjoin_nearest(pts[miss].to_crs(3857), poly.to_crs(3857), how="left")
            nn = nn[~nn.index.duplicated()]
            j.loc[miss, "shapeName"] = nn["shapeName"]
        out[col] = j.loc[df.index, "shapeName"].values
    return [province_key(p) for p in out["province"]], list(out["regency"])

# ---------------------------------------------------------------- mosques
def mosque_rows():
    rows, bad = [], 0
    for t, lat, lon, area in features("pow"):
        if t.get("religion") != "muslim":
            continue
        if not in_bbox(lat, lon, BBOX_INDONESIA):
            bad += 1; continue
        name = t.get("name", "")
        kind = "musholla" if MUSHOLLA.search(name) else "masjid"
        cap = None
        try:
            cap = float(re.sub(r"[^0-9.]", "", t.get("capacity", ""))) or None
        except ValueError:
            pass
        if area is not None and not (20 <= area <= 50000):
            area = None
        fac = ",".join(k for k in ("wheelchair", "toilets", "parking", "drinking_water")
                       if t.get(k) in ("yes", "designated", "limited"))
        rows.append(dict(
            mosque_id=f"OSM_{t.get('@type','x')[0]}{t.get('@id')}", name=name, kind=kind,
            lat=lat, lon=lon, area_m2=area, capacity_tag=cap, facilities=fac or None,
            study=in_bbox(lat, lon, BBOX_STUDY)))
    df = pd.DataFrame(rows)
    stats = {"raw_rows": len(df), "outside_indonesia": bad}
    # osmium exports a closed way twice (LineString and Polygon): keep the polygon
    df = (df.sort_values("area_m2", na_position="last")
            .drop_duplicates("mosque_id", keep="first").reset_index(drop=True))
    stats["unique_mosque_id"] = len(df)
    return df, stats

def capacity_model(df):
    """capacity_est: OSM tag > footprint estimate > median of same kind."""
    est = df["area_m2"] * PRAYABLE_SHARE / M2_PER_WORSHIPPER
    df["capacity_est"] = df["capacity_tag"].fillna(est)
    df["capacity_source"] = np.where(df["capacity_tag"].notna(), "tag",
                                     np.where(est.notna(), "footprint", "kind_median"))
    med = df.groupby("kind")["capacity_est"].median()
    miss = df["capacity_est"].isna()
    df.loc[miss, "capacity_est"] = df.loc[miss, "kind"].map(med)
    df["capacity_est"] = df["capacity_est"].clip(CAP_MIN, CAP_MAX).round()
    df["capacity_effective"] = (df["capacity_est"] * CAP_UTIL).round()
    df["confidence"] = df["capacity_source"].map(CONFIDENCE)
    return df, med

def light_dedup(df):
    """Drop the weaker record of any pair closer than DEDUP_M metres (a node and a
    building drawn for the same mosque). Not full entity resolution."""
    from scipy.spatial import cKDTree
    lat0 = np.radians(df["lat"].values)
    xy = np.c_[df["lon"].values * 111320 * np.cos(lat0), df["lat"].values * 110540]
    pairs = cKDTree(xy).query_pairs(DEDUP_M, output_type="ndarray")
    rank = df["capacity_source"].map({"tag": 0, "footprint": 1, "kind_median": 2}).values
    area = df["area_m2"].fillna(0).values
    drop = set()
    for a, b in pairs:
        if a in drop or b in drop:
            continue
        drop.add(b if (rank[a], -area[a]) <= (rank[b], -area[b]) else a)
    return df.drop(index=list(drop)).reset_index(drop=True), len(drop)

# ------------------------------------------------------------ population
def worldpop_r9():
    """Sum WorldPop 100 m pixels of the study box into H3 res-9 cells."""
    import rasterio
    from rasterio.windows import from_bounds
    s, w, n, e = BBOX_STUDY
    with rasterio.open(f"{RAW}/worldpop_idn_2020.tif") as src:
        win = from_bounds(w, s, e, n, src.transform)
        a = src.read(1, window=win).astype("float64")
        tr = src.window_transform(win)
        nod = src.nodata
    bad = (a < 0) | ~np.isfinite(a)
    if nod is not None:
        bad |= (a == nod)
    a[bad] = 0
    r, c = np.nonzero(a > 0)
    xs = tr.c + (c + 0.5) * tr.a
    ys = tr.f + (r + 0.5) * tr.e
    cells = [h3.latlng_to_cell(y, x, H3_MAIN) for y, x in zip(ys, xs)]
    return (pd.DataFrame({"h3_index": cells, "population": a[r, c]})
              .groupby("h3_index", as_index=False).sum())

def kontur(study_only):
    con = sqlite3.connect(f"{RAW}/kontur_ID.gpkg")
    tab = [r[0] for r in con.execute("select table_name from gpkg_contents where data_type='features'")][0]
    pop = pd.read_sql(f'select h3, population from "{tab}"', con)
    con.close()
    ll = np.array([h3.cell_to_latlng(c) for c in pop["h3"]])
    pop["lat"], pop["lon"] = ll[:, 0], ll[:, 1]
    if study_only:
        s, w, n, e = BBOX_STUDY
        pop = pop[(pop.lat >= s) & (pop.lat <= n) & (pop.lon >= w) & (pop.lon <= e)]
    return pop.reset_index(drop=True)

def poi_rows():
    rows = []
    for t, lat, lon, area in features("poi"):
        if not in_bbox(lat, lon, BBOX_STUDY):
            continue
        if t.get("landuse") == "industrial": cat = "industrial"
        elif t.get("railway") == "station": cat = "station"
        elif t.get("amenity") == "bus_station": cat = "bus_station"
        elif t.get("shop") == "mall": cat = "mall"
        elif t.get("amenity") in ("university", "college"): cat = "education"
        elif "office" in t: cat = "office"
        else: continue
        rows.append(dict(poi_id=f"{t.get('@type','x')[0]}{t.get('@id')}", category=cat,
                         lat=lat, lon=lon, weight=POI_W[cat]))
    return pd.DataFrame(rows).drop_duplicates("poi_id").reset_index(drop=True)

def demand_table(pop9, poi):
    """fact_demand_hex rows for res 9 and the res-8 aggregate."""
    poi = poi.copy()
    poi["h3_index"] = [h3.latlng_to_cell(a, b, H3_MAIN) for a, b in zip(poi.lat, poi.lon)]
    cnt = poi.pivot_table(index="h3_index", columns="category", values="poi_id",
                          aggfunc="count", fill_value=0)
    cnt.columns = [f"poi_{c}" for c in cnt.columns]
    day = (poi.assign(d=poi["category"].map(DAYTIME_PER_POI))
              .groupby("h3_index")["d"].sum().rename("daytime_population"))
    w = poi.groupby("h3_index")["weight"].sum().rename("poi_weight")
    df = pop9.set_index("h3_index").join([cnt, day, w], how="outer").fillna(0).reset_index()
    out = []
    for res in H3_RES_LIST:
        d = df.copy()
        if res != H3_MAIN:
            d["h3_index"] = [h3.cell_to_parent(c, res) for c in d["h3_index"]]
            d = d.groupby("h3_index", as_index=False).sum(numeric_only=True)
        ll = np.array([h3.cell_to_latlng(c) for c in d["h3_index"]])
        d["lat"], d["lon"] = ll[:, 0], ll[:, 1]
        d["res"] = res
        out.append(d)
    d = pd.concat(out, ignore_index=True)
    d["province"], d["regency"] = admin_join(d)
    share = d["province"].map(MUSLIM_SHARE).fillna(MUSLIM_SHARE_DEFAULT)
    d["muslim_population"] = d["population"] * share
    d["demand_resident"] = d["muslim_population"] * MALE_SHARE * ADULT_SHARE * ATTENDANCE
    d["demand_daytime"] = d["daytime_population"] * share * MALE_SHARE * ATTENDANCE
    d["demand_index"] = d["demand_resident"] + d["demand_daytime"]
    d["h3_prefix"] = [h3.cell_to_parent(c, H3_PREFIX_RES) for c in d["h3_index"]]
    return d

if __name__ == "__main__":
    t0 = time.time()
    spark = spark_session("imosque-lakehouse")
    log = {}

    # gold/dim_mosque
    m, st = mosque_rows()
    m, med = capacity_model(m)
    m, n_dup = light_dedup(m)
    st["dedup_50m_dropped"] = n_dup
    st["final"] = len(m)
    m["province"], m["regency"] = admin_join(m)
    m["h3_index"] = [h3.latlng_to_cell(a, b, H3_MAIN) for a, b in zip(m.lat, m.lon)]
    m["h3_r8"] = [h3.cell_to_parent(c, H3_COARSE) for c in m["h3_index"]]
    m["h3_prefix"] = [h3.cell_to_parent(c, H3_PREFIX_RES) for c in m["h3_index"]]
    m["province_p"], m["regency_p"] = m["province"].map(slug), m["regency"].map(slug)
    cols = ["mosque_id", "name", "kind", "lat", "lon", "h3_index", "h3_r8", "h3_prefix", "province",
            "regency", "area_m2", "capacity_est", "capacity_effective", "capacity_source",
            "confidence", "facilities", "study", "province_p", "regency_p"]
    (spark.createDataFrame(m[cols]).repartition("province_p", "regency_p")
          .sortWithinPartitions("h3_index").write.mode("overwrite")
          .partitionBy("province_p", "regency_p").parquet(f"{LAKE}/gold/dim_mosque"))
    s = m[m.study]
    log["mosques"] = st
    log["capacity_median_by_kind"] = med.round().to_dict()
    log["mosques_study"] = int(len(s))
    log["mosques_study_by_kind"] = s["kind"].value_counts().to_dict()
    log["mosques_by_province_top"] = m["province"].value_counts().head(10).to_dict()
    log["capacity_source_study"] = s["capacity_source"].value_counts().to_dict()
    log["capacity_effective_study_masjid"] = float(s.loc[s.kind == "masjid", "capacity_effective"].sum())
    log["regencies_national"] = int(m["regency"].nunique())

    # silver POI and places
    poi = poi_rows()
    spark.createDataFrame(poi).write.mode("overwrite").parquet(f"{LAKE}/silver/poi")
    log["poi_by_cat"] = poi["category"].value_counts().to_dict()
    pl = [dict(name=t["name"], place=t.get("place"), lat=lat, lon=lon)
          for t, lat, lon, _ in features("places") if t.get("name") and in_bbox(lat, lon, BBOX_STUDY)]
    pd.DataFrame(pl).to_parquet(f"{LAKE}/silver/places.parquet")
    log["places"] = len(pl)

    # gold/fact_demand_hex from WorldPop; Kontur kept as a cross-check column
    wp = worldpop_r9()
    ko = kontur(study_only=True)
    ko9 = pd.DataFrame([(c, p / 7) for c8, p in zip(ko["h3"], ko["population"])
                        for c in h3.cell_to_children(c8, H3_MAIN)], columns=["h3_index", "pop_kontur"])
    d = demand_table(wp, poi)
    d = d.merge(ko9.assign(res=H3_MAIN), on=["h3_index", "res"], how="left")
    d["province_p"], d["regency_p"] = d["province"].map(slug), d["regency"].map(slug)
    (spark.createDataFrame(d).repartition("res", "province_p", "regency_p")
          .sortWithinPartitions("h3_index").write.mode("overwrite")
          .partitionBy("res", "province_p", "regency_p").parquet(f"{LAKE}/gold/fact_demand_hex"))
    d9, d8 = d[d.res == H3_MAIN], d[d.res == H3_COARSE]
    k8 = ko[["h3", "population"]].rename(columns={"h3": "h3_index", "population": "kontur"}).merge(
        d8[["h3_index", "population"]], on="h3_index", how="inner")
    log["population"] = {
        "worldpop_study": float(d9["population"].sum()),
        "kontur_study": float(ko["population"].sum()),
        "cells_r9": int((d9.population > 0).sum()), "cells_r8": int((d8.population > 0).sum()),
        "pearson_r8_worldpop_vs_kontur": float(np.corrcoef(k8["kontur"], k8["population"])[0, 1]),
        "by_province": d9.groupby("province")["population"].sum().round().to_dict(),
        "regencies_study": int(d9["regency"].nunique()),
        "daytime_population": float(d9["daytime_population"].sum()),
        "demand_resident": float(d9["demand_resident"].sum()),
        "demand_daytime": float(d9["demand_daytime"].sum()),
    }

    # national Kontur r8 grid for the 5K vs 50K+ scalability run
    kn = kontur(study_only=False)
    kn["province"], _ = admin_join(kn)
    kn["province_p"] = kn["province"].map(slug)
    (spark.createDataFrame(kn[["h3", "population", "lat", "lon", "province", "province_p"]])
          .write.mode("overwrite").partitionBy("province_p").parquet(f"{LAKE}/silver/kontur_r8_national"))
    log["kontur_national"] = {"cells": int(len(kn)), "population": float(kn["population"].sum())}

    log["seconds"] = round(time.time() - t0, 1)
    json.dump(log, open(f"{OUT}/02_lakehouse_log.json", "w"), indent=2, default=str)
    print(json.dumps(log, indent=2, default=str))
