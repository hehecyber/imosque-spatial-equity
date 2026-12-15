"""Step 1 - Bronze ingest: download open data as-is (no cleaning here).

- OpenStreetMap Indonesia extract (Geofabrik PBF), filtered with osmium-tool:
    pow     amenity=place_of_worship (mosques/musholla kept in step 2)
    poi     daytime-activity features (industrial, office, campus, station, mall)
    places  named places (suburb/village/...) for readable output
- WorldPop Indonesia 2020, 100 m constrained (CC BY 4.0): main population grid
- Kontur Population Indonesia (H3 r8, HDX, CC BY 4.0): national grid for the
  scalability run and a cross-check of WorldPop
- geoBoundaries IDN ADM1/ADM2 (CC BY 4.0): province and regency for partitioning

OSM stands in for the iMosque dataset until it is shared; step 2 keeps the same
key (mosque_id) so the real data can replace it.
"""
import os, subprocess, sys, time, requests
sys.path.insert(0, os.path.dirname(__file__))
from config import RAW

PBF_URL = "https://download.geofabrik.de/asia/indonesia-latest.osm.pbf"
# Geofabrik throttled Colab to a few bytes/s on 15 Dec 2026; the openstreetmap.fr
# extract of the same region is used when Geofabrik fails.
PBF_MIRROR = "https://download.openstreetmap.fr/extracts/asia/indonesia-latest.osm.pbf"
WORLDPOP_URL = ("https://data.worldpop.org/GIS/Population/Global_2000_2020_Constrained/"
                "2020/BSGM/IDN/idn_ppp_2020_constrained.tif")
GB_API = "https://www.geoboundaries.org/api/current/gbOpen/IDN/{}/"

def sh(cmd):
    print("  $", cmd)
    subprocess.run(cmd, shell=True, check=True)

def download(url, path, timeout=1800):
    if os.path.exists(path) and os.path.getsize(path) > 0:
        print(f"  {path}: cached"); return
    t = time.time()
    with requests.get(url, stream=True, timeout=timeout) as r:
        r.raise_for_status()
        with open(path + ".part", "wb") as f:
            for chunk in r.iter_content(1 << 22):
                f.write(chunk)
    os.rename(path + ".part", path)
    print(f"  {path}: {os.path.getsize(path)/1e6:.0f} MB in {time.time()-t:.0f} s")

LAYERS = {
    "pow": "nwr/amenity=place_of_worship",
    "poi": ("nwr/landuse=industrial nwr/office nwr/amenity=university,college,bus_station "
            "nwr/railway=station nwr/shop=mall"),
    "places": "n/place=city,town,suburb,village,quarter,neighbourhood",
}

if __name__ == "__main__":
    src = []
    pbf = f"{RAW}/indonesia-latest.osm.pbf"
    print("[1/4] OSM Indonesia extract + osmium filter")
    try:
        download(PBF_URL, pbf, timeout=60)
        pbf_src = PBF_URL
    except Exception as e:
        print(f"  Geofabrik failed ({e}); using mirror")
        download(PBF_MIRROR, pbf)
        pbf_src = PBF_MIRROR
    for name, flt in LAYERS.items():
        out = f"{RAW}/{name}.geojsonseq"
        if os.path.exists(out):
            print(f"  {name}: cached"); continue
        sh(f"osmium tags-filter --overwrite -o {RAW}/{name}.osm.pbf {pbf} {flt}")
        sh(f"osmium export --overwrite -f geojsonseq -o {out} --attributes type,id {RAW}/{name}.osm.pbf")
        print(f"  {name}: {os.path.getsize(out)/1e6:.1f} MB")
    src.append(f"OpenStreetMap contributors (ODbL): {pbf_src}")

    print("[2/4] WorldPop 2020 constrained 100 m")
    download(WORLDPOP_URL, f"{RAW}/worldpop_idn_2020.tif")
    src.append(f"WorldPop (CC BY 4.0): {WORLDPOP_URL}")

    print("[3/4] Kontur population (HDX)")
    gpkg = f"{RAW}/kontur_ID.gpkg"
    if not os.path.exists(gpkg):
        meta = requests.get("https://data.humdata.org/api/3/action/package_show"
                            "?id=kontur-population-indonesia", timeout=60).json()
        res = sorted(meta["result"]["resources"], key=lambda r: r["name"])[-1]
        download(res["url"], gpkg + ".gz")
        sh(f"gunzip -f {gpkg}.gz")
        src.append(f"Kontur Population (CC BY 4.0): {res['name']} {res['url']}")

    print("[4/4] geoBoundaries ADM1 / ADM2")
    for lvl in ("ADM1", "ADM2"):
        meta = requests.get(GB_API.format(lvl), timeout=60).json()
        url = meta.get("simplifiedGeometryGeoJSON") or meta["gjDownloadURL"]
        download(url, f"{RAW}/gb_IDN_{lvl}.geojson")
        src.append(f"geoBoundaries {lvl} (CC BY 4.0): {url}")

    with open(f"{RAW}/SOURCES.txt", "a") as f:
        f.write(time.strftime("%Y-%m-%d") + "\n" + "\n".join(src) + "\n")
    print("done")
