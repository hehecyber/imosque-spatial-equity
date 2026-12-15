"""Convert the pipeline outputs (out/) into the small JSON files the dashboard API serves.

Usage: python dashboard/build_results.py <path to out/>

Reads only public, aggregated artefacts: H3 res-8 cells with at least 100 residents,
hashed mosque ids, and the step 3-6 logs. No raw data is read or written.
"""
import csv, json, re, sys
from pathlib import Path

import h3

OUT = Path(sys.argv[1] if len(sys.argv) > 1 else "out")
DST = Path(__file__).parent / "results"

POLY = re.compile(
    r"L\.polygon\(\s*(\[\[.*?\]\]),.*?`<div>\s*penduduk ([\d,]+) · permintaan Jumat ([\d,]+) · "
    r"desert (\d+)% · FOI median ([\d.,]+|nan)\s*</div>`", re.S)


def load(name):
    return json.loads((OUT / name).read_text())


def num(text):
    return float(text.replace(",", ""))


def cells():
    html = (OUT / "map_prayer_deserts.html").read_text()
    rows = []
    for ring, pop, demand, desert, foi in POLY.findall(html):
        pts = json.loads(ring)
        lat = sum(p[0] for p in pts) / len(pts)
        lon = sum(p[1] for p in pts) / len(pts)
        share = int(desert)
        rows.append({
            "h3": h3.latlng_to_cell(lat, lon, 8), "penduduk": int(num(pop)), "permintaan": int(num(demand)),
            "desert_persen": share, "foi": None if foi == "nan" else num(foi),
            # same rule as step 7: majority desert first, otherwise majority overflow
            "status": "desert" if share > 50 else "overflow"})
    expected = html.count("L.polygon(")
    assert len(rows) == expected, f"parsed {len(rows)} of {expected} polygons"
    assert len({r["h3"] for r in rows}) == expected, "duplicate H3 cells"
    return rows


def sites(name, ints, floats):
    with open(OUT / name) as fh:
        rows = list(csv.DictReader(fh))
    keep = ["h3_index", "regency", "nearest_place", "reason_codes"]
    return [{**{k: r[k] for k in keep}, **{k: int(float(r[k])) for k in ints}, **{k: float(r[k]) for k in floats}}
            for r in rows]


def main():
    lake, acc, loc, val, ben = (load(f) for f in (
        "02_lakehouse_log.json", "03_access_log.json", "04_site_log.json",
        "05_validation_log.json", "06_benchmark.json"))
    radius = [s for s in acc["scenarios"] if s["res"] == 9 and s["supply"] == "masjid"]
    files = {
        "ringkasan": {
            "masjid_studi": lake["mosques_study_by_kind"]["masjid"], "masjid_nasional": lake["mosques"]["final"],
            "penduduk_studi": round(lake["population"]["worldpop_study"]),
            "kursi_efektif": round(lake["capacity_effective_study_masjid"]),
            "jamaah_jumat": round(loc["total_demand"]), "penduduk_desert": round(loc["desert_pop"]),
            "radius": [{"radius_m": s["radius_m"], "desert": s["pop_share_desert"],
                        "overflow": s["pop_share_overflow"], "cukup": s["pop_share_ok"]} for s in radius]},
        "sel": cells(),
        "rekomendasi": sites("04_top25_sites.csv",
                             ["rank", "est_new_worshippers", "desert_demand_covered", "desert_pop_covered"],
                             ["lat", "lon", "mcda_score"]),
        "ekspansi": sites("04_top25_expansion.csv", ["rank", "est_new_worshippers"], ["lat", "lon"]),
        "metode": {"permintaan_desert": loc["desert_demand"], "per_n": loc["methods"], "ilp": loc["ilp"],
                   "bobot_ahp": loc["ahp_weights"], "cr_ahp": loc["ahp_consistency_ratio"],
                   "gini_sebelum": loc["gini_before"], "sesudah_25": loc["equity_after_25"],
                   "desert_sebelum": loc["desert_pop_share_before"]},
        "validasi": {"deteksi": val["planted_detection"], "deteksi_std": val["planted_detection_std"],
                     "rekomendasi": val["planted_recommender"], "ketahanan": val["robustness"],
                     "sensitivitas": val["sensitivity_desert_pop_share"], "dasar": val["base_desert_pop_share"]},
        "benchmark": {"penyimpanan": ben["storage"], "pipeline": ben["pipeline"], "join": ben["join"]},
    }
    DST.mkdir(exist_ok=True)
    for name, body in files.items():
        path = DST / f"{name}.json"
        path.write_text(json.dumps(body, ensure_ascii=False, separators=(",", ":")) + "\n")
        print(f"{path.name:20s} {path.stat().st_size/1024:8.1f} KB")


if __name__ == "__main__":
    main()
