"""Read-only API over the pipeline results, plus the built React app.

Run from the repo root: uvicorn dashboard.api.main:app --port 8010
"""
import json
from pathlib import Path
from typing import Optional

from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.staticfiles import StaticFiles

ROOT = Path(__file__).resolve().parents[1]
DATA = {p.stem: json.loads(p.read_text()) for p in (ROOT / "results").glob("*.json")}

app = FastAPI(title="iMosque Spatial Equity API", version="1.0.0")
app.add_middleware(GZipMiddleware, minimum_size=1024)


@app.get("/api/ringkasan")
def ringkasan():
    """Study-area totals and status shares per walking radius."""
    return DATA["ringkasan"]


@app.get("/api/sel")
def sel(status: Optional[str] = Query(None, pattern="^(desert|overflow)$")):
    """H3 res-8 cells (at least 100 residents) at the 1 km radius."""
    return [c for c in DATA["sel"] if status is None or c["status"] == status]


@app.get("/api/rekomendasi")
def rekomendasi(kabupaten: Optional[str] = None, limit: int = Query(25, ge=1, le=25)):
    """New waqf sites by rank, optionally for one regency."""
    rows = DATA["rekomendasi"]
    if kabupaten is not None:
        rows = [r for r in rows if r["regency"] == kabupaten]
        if not rows:
            raise HTTPException(404, f"Tidak ada rekomendasi untuk {kabupaten}")
    return rows[:limit]


@app.get("/api/ekspansi")
def ekspansi():
    """Existing masjid recommended for expansion."""
    return DATA["ekspansi"]


@app.get("/api/metode")
def metode():
    """Site-selection methods compared at N = 10, 25, 50, with the ILP check and Gini."""
    return DATA["metode"]


@app.get("/api/validasi")
def validasi():
    """Planted-desert validation, robustness and sensitivity."""
    return DATA["validasi"]


@app.get("/api/benchmark")
def benchmark():
    """Storage formats, pipeline scaling and spatial join timings."""
    return DATA["benchmark"]


# Last, so it never shadows /api. Missing until `npm run build` has been run.
if (ROOT / "web" / "dist").is_dir():
    app.mount("/", StaticFiles(directory=ROOT / "web" / "dist", html=True), name="web")
