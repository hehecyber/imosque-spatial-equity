"""Step 3 - Spatial Catchment Graph, Accessibility Score and Friday Overflow Index.

Graph (GraphFrames; the same schema loads into Neo4j with neo4j/load.cypher):
  (:DemandCell {h3, population, muslim_pop, daytime_pop, demand})
  (:Mosque {mosque_id, capacity_effective})
  (:DemandCell)-[:REACHES {distance_m, walk_min, g}]->(:Mosque)   distance <= r
  (:DemandCell)-[:ADJACENT]->(:DemandCell)                         H3 neighbours

Accessibility Score: two-step floating catchment area with a Gaussian walking
kernel g(d) = (exp(-d^2/2r^2) - exp(-1/2)) / (1 - exp(-1/2)), d <= r:
  R_j = capacity_eff_j / sum_i g_ij D_i ,  A_i = sum_j g_ij R_j   (seats per attendee)
Friday Overflow Index: FOI_i = sum_j demand_reach_j / sum_j capacity_eff_j over
the mosques j that cell i reaches (FOI > 1: the mosques around i overflow).
Prayer desert: no masjid within 500 m AND (FOI >= 1.2 or no masjid in reach)
AND A in the bottom population-weighted quartile.

Scenarios: res 9 and res 8 x radius 500/750/1000 m (masjid), plus masjid+musholla
at res 9 / 1 km. Outputs: gold/fact_access_hex, gold/mosque_load,
OUT/03_access_log.json, data/neo4j/*.csv (hashed ids).
"""
import hashlib, json, os, sys, time
import numpy as np
sys.path.insert(0, os.path.dirname(__file__))
from config import *
from sparkutil import spark_session, grid_disk_udf, k_for_radius, haversine
from pyspark.sql import functions as F, Window

E05 = float(np.exp(-0.5))

def gauss(d, r):
    return (F.exp(-(d * d) / (2.0 * r * r)) - E05) / (1 - E05)

def edges_for(mosq, cells, r, res):
    k = k_for_radius(r, res)
    cell_col = "h3_index" if res == H3_MAIN else "h3_r8"
    e = (mosq.withColumn("cell", F.explode(grid_disk_udf(k)(cell_col)))
             .join(cells.select(F.col("h3_index").alias("cell"), "clat", "clon", "demand_index"), "cell")
             .withColumn("dist", haversine("lat", "lon", "clat", "clon"))
             .where(F.col("dist") <= r)
             .withColumn("g", gauss(F.col("dist"), float(r))))
    return e.select("mosque_id", "cell", "dist", "g", "capacity_effective", "demand_index")

def access(edges, cells, r):
    load = (edges.groupBy("mosque_id", "capacity_effective")
                 .agg(F.sum(F.col("g") * F.col("demand_index")).alias("gdemand"),
                      F.sum("demand_index").alias("demand_reach"), F.count("*").alias("n_cells"))
                 .withColumn("R", F.when(F.col("gdemand") > 0, F.col("capacity_effective") / F.col("gdemand")).otherwise(0.0))
                 .withColumn("load_ratio", F.col("demand_reach") / F.col("capacity_effective")))
    acc = (edges.join(load.select("mosque_id", "R", "demand_reach"), "mosque_id")
                .groupBy("cell").agg(F.sum(F.col("g") * F.col("R")).alias("A"),
                                     (F.sum("demand_reach") / F.sum("capacity_effective")).alias("FOI"),
                                     F.count("*").alias("n_mosque"),
                                     F.min("dist").alias("nearest_m")))
    ca = (cells.join(acc, cells.h3_index == acc.cell, "left").drop("cell")
               .fillna({"A": 0.0, "n_mosque": 0}))
    # population-weighted quartile of A
    pdf = ca.select("population", "A").toPandas().sort_values("A")
    cum = pdf["population"].cumsum() / pdf["population"].sum()
    q = float(pdf["A"].values[np.searchsorted(cum.values, ACCESS_QUANTILE)])
    ca = (ca.withColumn("no_supply", F.col("n_mosque") == 0)
            .withColumn("desert_flag",
                        (F.coalesce(F.col("nearest_m"), F.lit(1e9)) > DESERT_NEAR_M)
                        & (F.col("no_supply") | (F.col("FOI") >= FOI_THRESHOLD))
                        & (F.col("A") <= q))
            .withColumn("status", F.when(F.col("desert_flag"), "desert")
                                   .when(F.col("FOI") > 1, "overflow").otherwise("ok")))
    return load, ca, q

def summarise(ca):
    p = ca.select("population", "muslim_population", "status", "no_supply", "A", "FOI").toPandas()
    tot = p["population"].sum()
    out = {f"pop_share_{s}": round(float(p.loc[p.status == s, "population"].sum() / tot), 4)
           for s in ("desert", "overflow", "ok")}
    out.update({f"cells_{s}": int((p.status == s).sum()) for s in ("desert", "overflow", "ok")})
    out["pop_share_no_masjid_in_r"] = round(float(p.loc[p.no_supply, "population"].sum() / tot), 4)
    out["muslim_unserved_in_r"] = float(p.loc[p.no_supply, "muslim_population"].sum())
    out["pop_share_foi_gt_1_2"] = round(float(p.loc[p.FOI >= FOI_THRESHOLD, "population"].sum() / tot), 4)
    w = p["population"].values; a = p["A"].values
    out["access_mean_popw"] = float(np.average(a, weights=w))
    return out

def hid(x):
    return hashlib.sha256((HASH_SALT + x).encode()).hexdigest()[:12]

if __name__ == "__main__":
    t0 = time.time()
    spark = spark_session("imosque-graph", graphframes=True)
    mos = spark.read.parquet(f"{LAKE}/gold/dim_mosque").where("study")
    fact = spark.read.parquet(f"{LAKE}/gold/fact_demand_hex").where("population > 0")
    log = {"scenarios": []}
    acc_tables, load_tables = [], []
    scen = [(res, r, "masjid") for res in H3_RES_LIST for r in RADII] + [(H3_MAIN, R_MAIN, "masjid+musholla")]
    for res, r, supply in scen:
        cells = (fact.where(F.col("res") == res)
                     .withColumnRenamed("lat", "clat").withColumnRenamed("lon", "clon").cache())
        ms = mos if supply != "masjid" else mos.where("kind = 'masjid'")
        ms = ms.select("mosque_id", "lat", "lon", "capacity_effective", "h3_index", "h3_r8")
        t1 = time.time()
        e = edges_for(ms, cells, r, res).cache()
        n_edges = e.count()
        load, ca, q = access(e, cells, r)
        ca = (ca.withColumn("res", F.lit(res)).withColumn("radius_m", F.lit(r))
                .withColumn("supply", F.lit(supply)))
        s = summarise(ca)
        s.update(res=res, radius_m=r, supply=supply, n_edges=n_edges, n_cells=cells.count(),
                 access_q25=q, seconds=round(time.time() - t1, 1))
        print(s)
        log["scenarios"].append(s)
        acc_tables.append(ca.select("h3_index", "res", "radius_m", "supply", "province", "regency",
                                    "province_p", F.col("clat").alias("lat"), F.col("clon").alias("lon"),
                                    "population", "muslim_population", "demand_index", "A", "FOI",
                                    "n_mosque", "nearest_m", "no_supply", "desert_flag", "status"))
        load_tables.append(load.withColumn("res", F.lit(res)).withColumn("radius_m", F.lit(r))
                               .withColumn("supply", F.lit(supply)))
        if (res, r, supply) == (H3_MAIN, R_MAIN, "masjid"):
            main = (e, load, ca, cells, ms)

    from functools import reduce
    (reduce(lambda a, b: a.unionByName(b), acc_tables)
        .withColumn("supply_p", F.regexp_replace("supply", "[^a-z]", "_"))
        .write.mode("overwrite").partitionBy("res", "radius_m", "supply_p", "province_p")
        .parquet(f"{LAKE}/gold/fact_access_hex"))
    (reduce(lambda a, b: a.unionByName(b), load_tables)
        .write.mode("overwrite").partitionBy("res", "radius_m", "supply").parquet(f"{LAKE}/gold/mosque_load"))

    # ------------------------------------------------ GraphFrames (res 9, 1 km)
    e, load, ca, cells, ms = main
    try:
        from graphframes import GraphFrame
        from graphframes.lib import AggregateMessages as AM
        vc = cells.select(F.col("h3_index").alias("id"), F.lit("DemandCell").alias("type"),
                          F.col("population"), F.col("muslim_population").alias("muslim_pop"),
                          F.col("daytime_population").alias("daytime_pop"),
                          F.col("demand_index").alias("demand"), F.lit(0.0).alias("cap"))
        vm = ms.select(F.col("mosque_id").alias("id"), F.lit("Mosque").alias("type"),
                       F.lit(0.0).alias("population"), F.lit(0.0).alias("muslim_pop"),
                       F.lit(0.0).alias("daytime_pop"), F.lit(0.0).alias("demand"),
                       F.col("capacity_effective").cast("double").alias("cap"))
        v = vc.unionByName(vm).cache()
        reaches = e.select(F.col("cell").alias("src"), F.col("mosque_id").alias("dst"),
                           F.lit("REACHES").alias("rel"), F.col("dist").alias("distance_m"),
                           (F.col("dist") / WALK_M_PER_MIN).alias("walk_min"), "g").cache()
        ids = cells.select("h3_index")
        adj = (cells.select(F.col("h3_index").alias("src"),
                            F.explode(grid_disk_udf(1)("h3_index")).alias("dst"))
                    .where("src != dst").join(ids.withColumnRenamed("h3_index", "dst"), "dst")
                    .select("src", "dst", F.lit("ADJACENT").alias("rel"),
                            F.lit(None).cast("double").alias("distance_m"),
                            F.lit(None).cast("double").alias("walk_min"), F.lit(None).cast("double").alias("g")))
        g = GraphFrame(v, reaches)
        # 2SFCA as two rounds of message passing (cell -> mosque -> cell)
        s1 = g.aggregateMessages(F.sum(AM.msg).alias("gd"), sendToDst=AM.edge["g"] * AM.src["demand"])
        v2 = v.join(s1, "id", "left").withColumn(
            "R", F.when(F.col("gd") > 0, F.col("cap") / F.col("gd")).otherwise(0.0))
        s2 = GraphFrame(v2, reaches).aggregateMessages(F.sum(AM.msg).alias("A_gf"),
                                                      sendToSrc=AM.edge["g"] * AM.dst["R"])
        diff = (s2.join(ca, s2.id == ca.h3_index)
                  .select(F.max(F.abs(F.col("A_gf") - F.col("A")))).first()[0])
        cc = g.connectedComponents()
        csz = cc.groupBy("component").count()
        # zones of inequality: label propagation on REACHES + ADJACENT
        gz = GraphFrame(v, reaches.unionByName(adj))
        lp = gz.labelPropagation(maxIter=5)
        zone = (lp.join(ca.select(F.col("h3_index").alias("id"), "desert_flag"), "id")
                  .groupBy("label").agg(F.sum("population").alias("pop"),
                                        F.sum(F.when(F.col("desert_flag"), F.col("population")).otherwise(0)).alias("pop_desert"))
                  .withColumn("share", F.col("pop_desert") / F.col("pop")))
        zp = zone.toPandas()
        # key mosques: PageRank on the undirected REACHES graph, and weighted degree
        und = reaches.select("src", "dst").unionByName(reaches.select(F.col("dst").alias("src"), F.col("src").alias("dst")))
        pr = GraphFrame(v.select("id", "type"), und).pageRank(resetProbability=0.15, maxIter=10)
        top_pr = (pr.vertices.where("type='Mosque'").orderBy(F.desc("pagerank")).limit(10)
                    .join(load.select(F.col("mosque_id").alias("id"), "demand_reach", "capacity_effective", "load_ratio"), "id")
                    .toPandas())
        top_pr["id"] = top_pr["id"].map(hid)
        log["graphframes"] = {
            "vertices": v.count(), "reaches_edges": reaches.count(), "adjacent_edges": adj.count(),
            "max_abs_diff_2sfca_sql_vs_messages": float(diff),
            "service_clusters": csz.count(),
            "largest_cluster_vertices": int(csz.agg(F.max("count")).first()[0]),
            "lpa_zones": int(len(zp)), "lpa_zones_pop_gt_1000": int((zp["pop"] > 1000).sum()),
            "lpa_zones_desert_majority": int(((zp["share"] > 0.5) & (zp["pop"] > 1000)).sum()),
            "lpa_pop_in_desert_majority_zones": float(zp.loc[(zp["share"] > 0.5) & (zp["pop"] > 1000), "pop"].sum()),
            "mosque_weighted_degree_mean": float(load.agg(F.avg("demand_reach")).first()[0]),
            "top_pagerank_mosques": top_pr.round(4).to_dict("records"),
        }
        # Neo4j import files (hashed mosque ids)
        nd = f"{BASE}/data/neo4j"; os.makedirs(nd, exist_ok=True)
        hudf = F.udf(hid)
        vc.toPandas().to_csv(f"{nd}/demand_cells.csv", index=False)
        vm.withColumn("id", hudf("id")).toPandas().to_csv(f"{nd}/mosques.csv", index=False)
        reaches.withColumn("dst", hudf("dst")).toPandas().to_csv(f"{nd}/reaches.csv", index=False)
        adj.select("src", "dst").toPandas().to_csv(f"{nd}/adjacent.csv", index=False)
    except Exception as ex:
        import traceback; traceback.print_exc()
        log["graphframes_error"] = str(ex)[:800]
    log["seconds"] = round(time.time() - t0, 1)
    json.dump(log, open(f"{OUT}/03_access_log.json", "w"), indent=2, default=str)
    print(json.dumps(log, indent=2, default=str))
