import { useEffect, useMemo, useRef, useState } from "react";
import L from "leaflet";
import { cellToBoundary } from "h3-js";
import { angka, juta, persen, Status, useApi } from "./lib.jsx";

const WARNA = { desert: "#b5352b", overflow: "#e08a4f", lokasi: "#1c5cab" };
const ALASAN = {
  DESERT_GAP: "di tengah prayer desert",
  HIGH_UNMET: "permintaan tak terlayani tinggi",
  NEAR_ACTIVITY: "dekat pusat aktivitas",
  LOW_ACCESS: "akses sangat rendah",
};

const el = (tag, text) => Object.assign(document.createElement(tag), { textContent: text });
function tip(judul, ...baris) {
  const box = document.createElement("div");
  box.append(el("strong", judul), ...baris.map((b) => el("div", b)));
  return box;
}

export default function Peta() {
  const ringkasan = useApi("/api/ringkasan");
  const sel = useApi("/api/sel");
  const rek = useApi("/api/rekomendasi");
  const eks = useApi("/api/ekspansi");
  const [kab, setKab] = useState("");
  const [jumlah, setJumlah] = useState(25);
  const [aktif, setAktif] = useState(null);
  const [tampil, setTampil] = useState({ desert: true, overflow: true, ekspansi: false });
  const node = useRef(null);
  const peta = useRef(null);
  const lapis = useRef({});
  const penanda = useRef({});

  const kabupaten = useMemo(() => [...new Set((rek.data ?? []).map((r) => r.regency))].sort(), [rek.data]);
  const lokasi = useMemo(
    () => (rek.data ?? []).filter((r) => r.rank <= jumlah && (!kab || r.regency === kab)),
    [rek.data, jumlah, kab],
  );

  useEffect(() => {
    const m = L.map(node.current, { preferCanvas: true, zoomControl: false }).setView([-6.33, 106.83], 10);
    L.control.zoom({ position: "topright", zoomInTitle: "Perbesar", zoomOutTitle: "Perkecil" }).addTo(m);
    L.tileLayer("https://tile.openstreetmap.org/{z}/{x}/{y}.png", {
      maxZoom: 18,
      className: "ubin",
      attribution: '&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a>, WorldPop, geoBoundaries',
    }).addTo(m);
    lapis.current = { desert: L.layerGroup(), overflow: L.layerGroup(), ekspansi: L.layerGroup(), lokasi: L.layerGroup().addTo(m) };
    peta.current = m;
    const ro = new ResizeObserver(() => m.invalidateSize());
    ro.observe(node.current);
    return () => {
      ro.disconnect();
      m.remove();
    };
  }, []);

  useEffect(() => {
    for (const c of sel.data ?? []) {
      L.polygon(cellToBoundary(c.h3), {
        stroke: false,
        fillColor: WARNA[c.status],
        fillOpacity: c.status === "desert" ? 0.58 : 0.42,
      })
        .bindTooltip(
          () =>
            tip(
              c.status === "desert" ? "Prayer desert" : "Overflow",
              `${angka(c.penduduk)} penduduk, ${angka(c.desert_persen)}% di prayer desert`,
              `${angka(c.permintaan)} jamaah Jumat`,
              c.foi === null ? "Tidak ada masjid dalam 1 km" : `Jamaah per kursi (FOI): ${angka(c.foi, 1)}`,
            ),
          { sticky: true },
        )
        .addTo(lapis.current[c.status]);
    }
    return () => ["desert", "overflow"].forEach((k) => lapis.current[k].clearLayers());
  }, [sel.data]);

  useEffect(() => {
    for (const r of eks.data ?? []) {
      L.circleMarker([r.lat, r.lon], { radius: 6, color: "#fff", weight: 2, fillColor: "#23303a", fillOpacity: 1 })
        .bindTooltip(() => tip(`Ekspansi ${r.rank}: ${r.nearest_place}`, r.regency, `+${angka(r.est_new_worshippers)} kursi (asumsi)`))
        .addTo(lapis.current.ekspansi);
    }
    return () => lapis.current.ekspansi.clearLayers();
  }, [eks.data]);

  useEffect(() => {
    for (const [k, on] of Object.entries(tampil)) {
      if (on) lapis.current[k].addTo(peta.current);
      else lapis.current[k].remove();
    }
  }, [tampil]);

  useEffect(() => {
    const g = lapis.current.lokasi;
    penanda.current = {};
    for (const r of lokasi) {
      penanda.current[r.rank] = L.marker([r.lat, r.lon], {
        icon: L.divIcon({ className: "pin", html: String(r.rank), iconSize: [26, 26] }),
        title: `Lokasi ${r.rank}, ${r.nearest_place}`,
        riseOnHover: true,
      })
        .bindTooltip(() => tip(`${r.rank}. ${r.nearest_place}`, r.regency, `Menjangkau ${angka(r.desert_demand_covered)} jamaah di prayer desert`), {
          offset: [12, 0],
        })
        .on("click", () => setAktif(r.rank))
        .addTo(g);
    }
    return () => g.clearLayers();
  }, [lokasi]);

  useEffect(() => {
    if (kab && lokasi.length) peta.current.fitBounds(L.latLngBounds(lokasi.map((r) => [r.lat, r.lon])).pad(0.4), { maxZoom: 13 });
    // refit only when the regency changes, not on every slider step
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [kab]);

  useEffect(() => {
    const r = lokasi.find((x) => x.rank === aktif);
    for (const [k, m] of Object.entries(penanda.current)) m.getElement()?.classList.toggle("aktif", Number(k) === aktif);
    if (!r) return;
    const reduce = matchMedia("(prefers-reduced-motion: reduce)").matches;
    peta.current.setView([r.lat, r.lon], 14, { animate: !reduce });
    document.getElementById(`lokasi-${aktif}`)?.scrollIntoView({ block: "nearest" });
  }, [aktif, lokasi]);

  const error = ringkasan.error || sel.error || rek.error || eks.error;
  const r1 = ringkasan.data?.radius.find((r) => r.radius_m === 1000);
  const jangkau = lokasi.reduce((a, r) => a + r.desert_demand_covered, 0);
  const kursi = lokasi.reduce((a, r) => a + r.est_new_worshippers, 0);

  return (
    <div className="peta-layout">
      <aside className="panel">
        {error || !r1 || !rek.data ? (
          <Status error={error} />
        ) : (
          <>
            <section>
              <h1>
                {persen(r1.desert)} penduduk Jabodetabek tinggal di <em>prayer desert</em>
              </h1>
              <p>
                Itu {juta(ringkasan.data.penduduk_desert)} orang tanpa masjid dalam 500 m dan dengan akses kursi Jumat terendah.
                Sebanyak {persen(r1.overflow)} lainnya dekat masjid, tetapi masjidnya kelebihan jamaah.
              </p>
              <p className="catatan">
                {juta(ringkasan.data.jamaah_jumat)} jamaah Jumat berbanding {juta(ringkasan.data.kursi_efektif)} kursi di{" "}
                {angka(ringkasan.data.masjid_studi)} masjid. Radius jalan kaki 1 km.
              </p>
            </section>

            <section className="saring">
              <h2>Lokasi wakaf masjid baru</h2>
              <label>
                Kabupaten/kota
                <select value={kab} onChange={(e) => (setAktif(null), setKab(e.target.value))}>
                  <option value="">Semua</option>
                  {kabupaten.map((k) => (
                    <option key={k}>{k}</option>
                  ))}
                </select>
              </label>
              <label>
                <span>
                  Ambil peringkat 1 sampai <b>{jumlah}</b>
                </span>
                <input type="range" min="1" max="25" value={jumlah} onChange={(e) => (setAktif(null), setJumlah(+e.target.value))} />
              </label>
              <dl aria-live="polite">
                <div>
                  <dt>Jamaah desert terjangkau</dt>
                  <dd>{angka(jangkau)}</dd>
                </div>
                <div>
                  <dt>Kursi baru</dt>
                  <dd>{angka(kursi)}</dd>
                </div>
              </dl>
              <p className="catatan">
                Terjangkau berarti tinggal dalam radius 1 km dari lokasi. Kursi baru memakai asumsi 1.000 per masjid, jadi satu masjid
                belum menampung semuanya.
              </p>
            </section>

            {lokasi.length ? (
              <ol className="daftar">
                {lokasi.map((r) => (
                  <li key={r.rank} id={`lokasi-${r.rank}`}>
                    <button aria-pressed={aktif === r.rank} onClick={() => setAktif(r.rank)}>
                      <span className="nomor">{r.rank}</span>
                      <span className="nama">
                        <b>{r.nearest_place}</b>
                        <small>{r.regency}</small>
                        {aktif === r.rank && (
                          <small>
                            Dipilih karena {r.reason_codes.split(";").map((k) => ALASAN[k] ?? k).join(", ")}. Skor MCDA{" "}
                            {angka(r.mcda_score, 2)}.
                          </small>
                        )}
                      </span>
                      <span className="nilai">{angka(r.desert_demand_covered)}</span>
                    </button>
                  </li>
                ))}
              </ol>
            ) : (
              <p className="status">Tidak ada lokasi {kab} di peringkat 1 sampai {jumlah}. Geser peringkatnya ke kanan.</p>
            )}
          </>
        )}
      </aside>

      <div className="kanvas">
        <div ref={node} className="leaflet" role="region" aria-label="Peta prayer desert dan lokasi wakaf" />
        <fieldset className="legenda">
          <legend>Lapisan peta</legend>
          {[
            ["desert", "Prayer desert", WARNA.desert],
            ["overflow", "Dekat masjid, overflow", WARNA.overflow],
            ["ekspansi", "25 masjid untuk diperluas", "#23303a"],
          ].map(([k, nama, warna]) => (
            <label key={k}>
              <input type="checkbox" checked={tampil[k]} onChange={(e) => setTampil({ ...tampil, [k]: e.target.checked })} />
              <i className={k === "ekspansi" ? "bulat" : ""} style={{ background: warna }} />
              {nama}
            </label>
          ))}
        </fieldset>
        {!sel.data && !error && <p className="memuat">Memuat sel peta…</p>}
      </div>
    </div>
  );
}
