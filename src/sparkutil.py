"""Spark helpers: session, H3 UDFs, haversine distance column."""
import math
import pandas as pd
import h3
from pyspark.sql import SparkSession, functions as F, types as T

GRAPHFRAMES_PKG = "graphframes:graphframes:0.8.3-spark3.5-s_2.12"

JAVA_OPTS = ("-Dio.netty.tryReflectionSetAccessible=true "
             "--add-opens=java.base/java.nio=ALL-UNNAMED "
             "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED "
             "--add-opens=java.base/java.lang=ALL-UNNAMED "
             "--add-opens=java.base/java.util=ALL-UNNAMED")

def spark_session(name, graphframes=False):
    import os
    j17 = "/usr/lib/jvm/java-17-openjdk-amd64"
    if os.path.isdir(j17):                      # Spark 3.5 is tested on Java 17
        os.environ["JAVA_HOME"] = j17
    pk = (f"--packages {GRAPHFRAMES_PKG} --repositories https://repos.spark-packages.org "
          if graphframes else "")
    os.environ["PYSPARK_SUBMIT_ARGS"] = (
        f'{pk}--driver-memory 8g --driver-java-options "{JAVA_OPTS}" pyspark-shell')
    b = (SparkSession.builder.appName(name).master("local[*]")
         .config("spark.driver.memory", "8g")
         .config("spark.sql.shuffle.partitions", "16")
         .config("spark.sql.execution.arrow.pyspark.enabled", "true"))
    if graphframes:
        b = b.config("spark.jars.repositories", "https://repos.spark-packages.org")
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.sparkContext.setCheckpointDir("/tmp/spark-ckpt")
    return spark

def h3_cell_udf(res):
    @F.pandas_udf(T.StringType())
    def f(lat: pd.Series, lon: pd.Series) -> pd.Series:
        return pd.Series([h3.latlng_to_cell(a, b, res) for a, b in zip(lat, lon)])
    return f

def grid_disk_udf(k):
    @F.pandas_udf(T.ArrayType(T.StringType()))
    def f(cell: pd.Series) -> pd.Series:
        return pd.Series([list(h3.grid_disk(c, k)) for c in cell])
    return f

def k_for_radius(radius_m, res=9):
    # centre-to-centre spacing of neighbouring cells = sqrt(3) * edge length
    edge = h3.average_hexagon_edge_length(res, unit="m")
    return int(math.ceil(radius_m / (math.sqrt(3) * edge))) + 1

def haversine(lat1, lon1, lat2, lon2):
    """Great-circle distance in metres as a Spark column expression."""
    r = 6371000.0
    p1, p2 = F.radians(lat1), F.radians(lat2)
    dphi = p2 - p1
    dl = F.radians(lon2) - F.radians(lon1)
    a = F.sin(dphi / 2) ** 2 + F.cos(p1) * F.cos(p2) * F.sin(dl / 2) ** 2
    return 2 * r * F.asin(F.sqrt(a))
