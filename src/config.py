"""Shared settings for the iMosque Spatial Equity pipeline (Kelompok 4).

Every number that is an assumption (not measured) is marked ASSUMPTION and is
varied in the sensitivity analysis (src/05_validation.py).
"""
import os

BASE = os.environ.get("IMOSQUE_BASE", "/content/imosque")
RAW = f"{BASE}/data/raw"          # bronze: files as downloaded
LAKE = f"{BASE}/data/lake"        # silver/gold: Parquet tables
PRIVATE = f"{BASE}/data/private"  # exports that still carry raw mosque_id (never committed)
OUT = f"{BASE}/out"               # public artefacts: figures, aggregated tables, map, logs

# Study area (priority region of the Pekan 2 MVP): Jabodetabek bounding box
BBOX_STUDY = (-6.75, 106.45, -6.00, 107.25)          # south, west, north, east
BBOX_INDONESIA = (-11.2, 94.7, 6.3, 141.1)            # coordinate validation

# H3 grids: res 8 (~0.74 km2) is the national grid, res 9 (~0.11 km2) is used for
# dense areas. Jabodetabek is dense, so res 9 is the main grid there and res 8
# is the sensitivity case.
H3_MAIN = 9
H3_COARSE = 8
H3_RES_LIST = [9, 8]
H3_PREFIX_RES = 3                 # h3_prefix column (sort key inside files)

RADII = [500, 750, 1000]          # walking catchment (m)
R_MAIN = 1000
WALK_M_PER_MIN = 80               # walk_min on REACHES edges (4.8 km/h)

# Friday-prayer demand. Muslim share per province: Kemenag/Dukcapil via Databoks
# (DKI Jakarta 83.86% 2023, Banten 94.8% 2023, Jawa Barat 97.31% 2021).
MUSLIM_SHARE = {"DKI Jakarta": 0.8386, "Banten": 0.948, "Jawa Barat": 0.9731}
MUSLIM_SHARE_DEFAULT = 0.87       # national share, for other provinces
MALE_SHARE = 0.5
ADULT_SHARE = 0.76                # age >= 15 (obliged to attend)
ATTENDANCE = 1.0                  # ASSUMPTION: share of obliged men who attend

# Daytime population from POI (workers/students present on Friday noon).
# ASSUMPTION: rough people per mapped feature; switched off in a sensitivity run.
DAYTIME_PER_POI = {"industrial": 300, "office": 50, "education": 500,
                   "station": 200, "bus_station": 100, "mall": 200}
POI_W = {"industrial": 3.0, "office": 1.0, "education": 2.0,
         "station": 3.0, "bus_station": 2.0, "mall": 2.0}

# Capacity
M2_PER_WORSHIPPER = 0.8           # one row space (~1.2 m x 0.65 m)
PRAYABLE_SHARE = 0.75             # share of footprint usable as prayer hall
CAP_UTIL = 0.8                    # capacity_effective = capacity_est x 0.8
CAP_MIN, CAP_MAX = 30, 10000
CONFIDENCE = {"tag": 0.9, "footprint": 0.6, "kind_median": 0.3}
DEDUP_M = 50                      # light dedup: points closer than 50 m

# Prayer desert rule (thresholds are tested in the sensitivity analysis):
# no masjid within 500 m AND (FOI >= 1.2 or no masjid in reach) AND
# accessibility in the bottom population-weighted quartile
FOI_THRESHOLD = 1.2
DESERT_NEAR_M = 500
ACCESS_QUANTILE = 0.25

# Site selection
NEW_SITE_CAPACITY = 1000          # ASSUMPTION: seats of a new waqf mosque
EXPANSION_SEATS = 500             # ASSUMPTION: seats added by an expansion
TOP_N = [10, 25, 50]
N_CANDIDATES = 6000
MCDA_BETA = 0.5                   # weight of the MCDA context score in the MCLP gain
# AHP pairwise judgements (Saaty 1-9) for the criteria, in this order:
CRITERIA = ["demand_gap", "new_worshippers", "economic_activity", "access_deficit"]
AHP_MATRIX = [[1,   1,   3,   2],
              [1,   1,   3,   2],
              [1/3, 1/3, 1,   1/2],
              [1/2, 1/2, 2,   1]]

# Validation
PLANT_ZONES = 30                  # planted deserts per run
PLANT_RADIUS_M = 600              # masjid removed within this radius of a zone centre
PLANT_RUNS = 5
SEED = 42

# Public artefacts: hash mosque_id, suppress small cells
HASH_SALT = os.environ.get("IMOSQUE_SALT", "kelompok4-uas")
SUPPRESS_POP = 100

for p in (RAW, LAKE, PRIVATE, OUT):
    os.makedirs(p, exist_ok=True)
