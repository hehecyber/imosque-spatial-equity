from fastapi.testclient import TestClient

from dashboard.api.main import app

client = TestClient(app)


def get(path, **params):
    r = client.get(path, params=params)
    assert r.status_code == 200, r.text
    return r.json()


def test_headline_numbers_match_the_paper():
    r1km = next(r for r in get("/api/ringkasan")["radius"] if r["radius_m"] == 1000)
    assert round(r1km["desert"], 3) == 0.248 and round(r1km["overflow"], 3) == 0.752
    covered = get("/api/metode")["per_n"]["N25"]["mclp_mcda"]["desert_demand_covered"]
    assert round(covered) == 362_981
    # the per-site column is marginal, so the list adds up to the method total
    assert abs(sum(r["desert_demand_covered"] for r in get("/api/rekomendasi")) - covered) < 25


def test_cells_respect_suppression_and_status_filter():
    cells = get("/api/sel")
    assert min(c["penduduk"] for c in cells) >= 100
    parts = [get("/api/sel", status=s) for s in ("desert", "overflow")]
    assert sum(map(len, parts)) == len(cells)
    assert {c["status"] for c in parts[0]} == {"desert"}


def test_recommendation_filters():
    rows = get("/api/rekomendasi", kabupaten="Kota Bekasi", limit=2)
    assert [r["regency"] for r in rows] == ["Kota Bekasi"] * 2
    assert rows[0]["rank"] < rows[1]["rank"]
    assert client.get("/api/rekomendasi", params={"kabupaten": "Surabaya"}).status_code == 404
    assert client.get("/api/rekomendasi", params={"limit": 0}).status_code == 422
    assert client.get("/api/sel", params={"status": "lain"}).status_code == 422


def test_expansion_ids_are_hashed():
    # raw OSM ids look like n123 / w123 or osm-...; step 2 publishes 12 hex chars
    assert all(len(r["h3_index"]) == 12 and int(r["h3_index"], 16) >= 0 for r in get("/api/ekspansi"))
