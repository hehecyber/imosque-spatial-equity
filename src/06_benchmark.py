"""Step 6 - Lakehouse benchmarks.

A. Storage and query on gold/dim_mosque (national), replicated x1, x10, x50
   (replicas get new ids and a small coordinate jitter; used only for scaling):
     csv | parquet_snappy | parquet_zstd | parquet_province (partitioned by
     province, sorted by h3_index) | parquet_h3r5 (first layout, partitioned by
     H3 res-5: negative control)
   Q1 aggregate per province, Q2 one province (partition pruning), Q3 lookup of
   20 h3_index values.
B. Pipeline runtime: catchment graph + 2SFCA for a 5,000-masjid sample, all
   study masjid, and every masjid in Indonesia on the national H3 r8 grid,
   with Spark stage/task/shuffle metrics from the Spark REST API.
C. Spatial join: naive cross join vs H3 k-ring join (time, pair recall).
"""
import json, os, shutil, statistics, subprocess, sys, time
import requests
sys.path.insert(0, os.path.dirname(__file__))
from config import *
from sparkutil import spark_session, h3_cell_udf, grid_disk_udf, k_for_radius, haversine
from pyspark.sql import functions as F

BENCH = "/tmp/bench"

def du(path):
    return int(subprocess.check_output(["du", "-sb", path]).split()[0])

def nfiles(path):
    return sum(len([f for f in fs if f.endswith((".parquet", ".csv"))]) for _, _, fs in os.walk(path))

def timed(fn, reps=3):
    ts = []
    for _ in range(reps):
        t = time.time(); fn(); ts.append(time.time() - t)
    return round(statistics.median(ts), 3)

class StageMeter:
    def __init__(self, spark):
        self.url = spark.sparkContext.uiWebUrl
        self.app = spark.sparkContext.applicationId
    def _stages(self):
        try:
            return requests.get(f"{self.url}/api/v1/applications/{self.app}/stages", timeout=30).json()
        except Exception:
            return []
    def start(self):
        self.seen = {(s["stageId"], s["attemptId"]) for s in self._stages()}
    def stop(self):
        new = [s for s in self._stages() if (s["stageId"], s["attemptId"]) not in self.seen]
        return {"stages": len(new), "tasks": sum(s.get("numTasks", 0) for s in new),
                "failed_tasks": sum(s.get("numFailedTasks", 0) for s in new),
                "shuffle_read_mb": round(sum(s.get("shuffleReadBytes", 0) for s in new) / 1e6, 1),
                "shuffle_write_mb": round(sum(s.get("shuffleWriteBytes", 0) for s in new) / 1e6, 1)}

def graph_job(mos, cells, res, r):
    k = k_for_radius(r, res)
    e = (mos.withColumn("cell", F.explode(grid_disk_udf(k)("h3")))
            .join(cells.select(F.col("h3").alias("cell"), "clat", "clon", "demand"), "cell")
            .withColumn("dist", haversine("lat", "lon", "clat", "clon")).where(F.col("dist") <= r))
    load = (e.groupBy("mosque_id", "cap").agg(F.sum("demand").alias("dsum"))
             .withColumn("R", F.col("cap") / F.col("dsum")))
    acc = e.join(load.select("mosque_id", "R"), "mosque_id").groupBy("cell").agg(F.sum("R").alias("A"))
    return e.count(), acc.count()

if __name__ == "__main__":
    spark = spark_session("imosque-bench")
    meter = StageMeter(spark)
    dim = spark.read.parquet(f"{LAKE}/gold/dim_mosque")
    base = dim.select("mosque_id", "name", "kind", "lat", "lon", "h3_index", "province",
                      "province_p", "capacity_effective").cache()
    n0 = base.count()
    keys = [r[0] for r in base.orderBy(F.rand(3)).limit(20).select("h3_index").collect()]
    prov = "jawa_barat"
    out = {"mosques_national": n0, "storage": [], "pipeline": [], "join": []}

    # ---------------------------------------------------------------- A
    for x in (1, 10, 50):
        df = base
        if x > 1:
            df = (base.crossJoin(spark.range(x).withColumnRenamed("id", "rep"))
                      .withColumn("mosque_id", F.concat_ws("_", "mosque_id", "rep"))
                      .withColumn("lat", F.col("lat") + (F.rand(1) - 0.5) * 0.002)
                      .withColumn("lon", F.col("lon") + (F.rand(2) - 0.5) * 0.002)
                      .drop("rep"))
        df = df.withColumn("h3_5", h3_cell_udf(5)("lat", "lon")).cache()
        rows = df.count()
        paths = {f: f"{BENCH}/{f}_{x}" for f in
                 ("csv", "parquet_snappy", "parquet_zstd", "parquet_province", "parquet_h3r5")}
        wt = {}
        t = time.time(); df.write.mode("overwrite").option("header", True).csv(paths["csv"]); wt["csv"] = time.time() - t
        t = time.time(); df.write.mode("overwrite").option("compression", "snappy").parquet(paths["parquet_snappy"]); wt["parquet_snappy"] = time.time() - t
        t = time.time(); df.write.mode("overwrite").option("compression", "zstd").parquet(paths["parquet_zstd"]); wt["parquet_zstd"] = time.time() - t
        t = time.time()
        (df.repartition("province_p").sortWithinPartitions("h3_index").write.mode("overwrite")
           .partitionBy("province_p").parquet(paths["parquet_province"])); wt["parquet_province"] = time.time() - t
        t = time.time(); df.write.mode("overwrite").partitionBy("h3_5").parquet(paths["parquet_h3r5"]); wt["parquet_h3r5"] = time.time() - t
        for fmt, p in paths.items():
            def rd():
                spark.catalog.clearCache()
                if fmt == "csv":
                    return spark.read.option("header", True).option("inferSchema", True).csv(p)
                return spark.read.parquet(p)
            q1 = timed(lambda: rd().groupBy("province").agg(F.sum("capacity_effective")).collect())
            q2 = timed(lambda: rd().where(F.col("province_p") == prov)
                       .groupBy("kind").agg(F.count("*"), F.sum("capacity_effective")).collect())
            q3 = timed(lambda: rd().where(F.col("h3_index").isin(keys)).select("mosque_id").collect())
            rec = dict(replication=x, rows=rows, format=fmt, bytes=du(p), files=nfiles(p),
                       write_s=round(wt[fmt], 2), q1_agg_province_s=q1, q2_one_province_s=q2,
                       q3_lookup20_s=q3)
            print(rec); out["storage"].append(rec)
        df.unpersist()
        shutil.rmtree(BENCH, ignore_errors=True)

    # ---------------------------------------------------------------- B
    r = R_MAIN
    fact9 = (spark.read.parquet(f"{LAKE}/gold/fact_demand_hex").where(f"res={H3_MAIN} and population>0")
                  .select(F.col("h3_index").alias("h3"), F.col("lat").alias("clat"),
                          F.col("lon").alias("clon"), F.col("demand_index").alias("demand"))).cache()
    study = (dim.where("study and kind='masjid'")
                .select("mosque_id", "lat", "lon", F.col("h3_index").alias("h3"),
                        F.col("capacity_effective").alias("cap"))).cache()
    nat = (dim.where("kind='masjid'").select("mosque_id", "lat", "lon", F.col("h3_r8").alias("h3"),
                                             F.col("capacity_effective").alias("cap"))).cache()
    kn = (spark.read.parquet(f"{LAKE}/silver/kontur_r8_national").where("population>0")
               .select("h3", F.col("lat").alias("clat"), F.col("lon").alias("clon"),
                       (F.col("population") * 0.87 * MALE_SHARE * ADULT_SHARE).alias("demand"))).cache()
    for c in (fact9, study, nat, kn):
        c.count()
    cases = [("sample_5000_masjid_r9", study.orderBy(F.rand(11)).limit(5000).cache(), fact9, H3_MAIN),
             ("study_all_masjid_r9", study, fact9, H3_MAIN),
             ("national_all_masjid_r8", nat, kn, H3_COARSE)]
    for name, m, c, res in cases:
        nm, ncell = m.count(), c.count()
        meter.start(); t = time.time()
        ne, na = graph_job(m, c, res, r)
        rec = dict(case=name, masjid=nm, cells=ncell, res=res, edges=ne, cells_reached=na,
                   seconds=round(time.time() - t, 1), **meter.stop())
        print(rec); out["pipeline"].append(rec)

    # ---------------------------------------------------------------- C
    k = k_for_radius(r, H3_MAIN)
    cells = fact9.select(F.col("h3").alias("cell"), "clat", "clon").cache(); nc = cells.count()
    for nmos in (500, 1000, 2000, 4000):
        sm = study.orderBy(F.rand(7)).limit(nmos).cache(); sm.count()
        def naive():
            return (sm.crossJoin(cells).withColumn("d", haversine("lat", "lon", "clat", "clon"))
                      .where(F.col("d") <= r).select("mosque_id", "cell"))
        def kring():
            return (sm.withColumn("cell", F.explode(grid_disk_udf(k)("h3")))
                      .join(cells, "cell").withColumn("d", haversine("lat", "lon", "clat", "clon"))
                      .where(F.col("d") <= r).select("mosque_id", "cell"))
        tn = timed(lambda: naive().count(), reps=1)
        tk = timed(lambda: kring().count(), reps=3)
        a, b = naive(), kring()
        na, nb = a.count(), b.count()
        rec = dict(mosques=nmos, cells=nc, candidate_pairs_naive=nmos * nc, naive_s=tn, h3_kring_s=tk,
                   pairs_naive=na, pairs_kring=nb, recall=round(b.intersect(a).count() / max(na, 1), 4))
        print(rec); out["join"].append(rec)
    json.dump(out, open(f"{OUT}/06_benchmark.json", "w"), indent=2)
