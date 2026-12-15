import { useState } from "react";
import { angka, Batang, persen, Pilihan, Status, useApi } from "./lib.jsx";

const METODE = [
  ["mclp_mcda", "MCLP + MCDA (dipakai)"],
  ["mclp_plain", "MCLP saja"],
  ["mcda_only", "MCDA saja"],
  ["random_mean20", "Acak, rata-rata 20 kali"],
  ["top_population", "Penduduk terpadat"],
];

export function Metode() {
  const { data, error } = useApi("/api/metode");
  const [n, setN] = useState("N25");
  if (!data) return <Status error={error} />;
  const m = data.per_n[n];
  const kali = m.mclp_mcda.desert_demand_covered / m.random_mean20.desert_demand_covered;
  return (
    <article className="halaman">
      <h1>Lokasi pilihan menjangkau {angka(kali, 1)} kali lebih banyak jamaah daripada lokasi acak</h1>
      <p>
        {n.slice(1)} lokasi dari MCLP + MCDA menjangkau {persen(m.share_desert_demand_covered)} jamaah di prayer desert. MCDA hampir tidak
        mengubah cakupan MCLP, gunanya menambahkan pertimbangan aktivitas ekonomi dan akses.
      </p>
      <Pilihan label="Jumlah lokasi" value={n} onChange={setN} options={[["N10", "10"], ["N25", "25"], ["N50", "50"]]} />
      <Batang
        judul="Jamaah prayer desert yang terjangkau"
        format={angka}
        rows={METODE.map(([k, label], i) => ({ label, nilai: m[k].desert_demand_covered, utama: i === 0 }))}
      />

      <h2>Apakah hasil greedy sudah optimal?</h2>
      <p>
        Di Kabupaten Bogor ({angka(data.ilp.candidates)} kandidat), greedy dan solusi eksak ILP sama-sama menjangkau{" "}
        {angka(data.ilp.greedy)} jamaah. Pembuktian ini hanya dilakukan di satu kabupaten.
      </p>

      <h2>Dampak 25 masjid baru terhadap pemerataan</h2>
      <p>
        Dampaknya kecil. Penduduk di prayer desert turun dari {persen(data.desert_sebelum)} menjadi{" "}
        {persen(data.sesudah_25.mclp_mcda.desert_pop_share)}, dan Gini akses dari {angka(data.gini_sebelum, 3)} menjadi{" "}
        {angka(data.sesudah_25.mclp_mcda.gini, 3)}. Dua puluh lima masjid belum cukup untuk kekurangan sebesar ini.
      </p>
    </article>
  );
}

const SENSI = [
  ["radius_500", "Radius 500 m"],
  ["radius_750", "Radius 750 m"],
  ["access_quantile_0.30", "Batas akses kuantil 0,30"],
  ["near_300m", "Jarak masjid terdekat 300 m"],
  ["radius_1000", "Pengaturan dasar (1 km)"],
  ["capacity_x0.8", "Kapasitas dikali 0,8"],
  ["capacity_x1.2", "Kapasitas dikali 1,2"],
  ["near_750m", "Jarak masjid terdekat 750 m"],
  ["access_quantile_0.20", "Batas akses kuantil 0,20"],
];

export function Validasi() {
  const { data, error } = useApi("/api/validasi");
  if (!data) return <Status error={error} />;
  const d = data.deteksi;
  const s = data.deteksi_std;
  return (
    <article className="halaman">
      <h1>Prayer desert buatan terdeteksi dengan presisi {angka(d.precision, 2)} dan recall {angka(d.recall, 2)}</h1>
      <p>
        Tidak ada data acuan prayer desert yang sebenarnya. Karena itu sejumlah masjid dihapus dari data untuk membuat desert tiruan,
        lalu pipeline diuji apakah bisa menemukannya.
      </p>
      <Batang
        judul="Skor deteksi, rata-rata ulangan (maksimum 1)"
        max={1}
        format={(v) => angka(v, 2)}
        rows={[
          { label: `Presisi (± ${angka(s.precision, 2)})`, nilai: d.precision },
          { label: `Recall (± ${angka(s.recall, 2)})`, nilai: d.recall },
          { label: `F1 (± ${angka(s.f1, 2)})`, nilai: d.f1, utama: true },
          { label: `PR-AUC (± ${angka(s.pr_auc, 2)})`, nilai: d.pr_auc },
        ]}
      />

      <h2>Radius paling menentukan hasil</h2>
      <p>
        Mengubah kapasitas masjid ±20% hampir tidak mengubah angkanya. Memendekkan radius jalan kaki ke 500 m menaikkannya menjadi{" "}
        {persen(data.sensitivitas.radius_500)}.
      </p>
      <Batang
        judul="Penduduk di prayer desert menurut asumsi"
        format={(v) => persen(v)}
        rows={SENSI.map(([k, label]) => ({ label, nilai: data.sensitivitas[k], utama: k === "radius_1000" })).sort((a, b) => b.nilai - a.nilai)}
      />
      <p className="catatan">
        OpenStreetMap belum memetakan semua masjid, terutama di beberapa kawasan industri. Perlakukan daftar lokasi sebagai daftar
        pendek untuk dicek di lapangan.
      </p>
    </article>
  );
}

const FORMAT = [
  ["csv", "CSV"],
  ["parquet_snappy", "Parquet Snappy"],
  ["parquet_zstd", "Parquet Zstd"],
  ["parquet_province", "Parquet per provinsi"],
  ["parquet_h3r5", "Parquet per H3 res 5"],
];

export function Benchmark() {
  const { data, error } = useApi("/api/benchmark");
  const [q, setQ] = useState("q1_agg_province_s");
  if (!data) return <Status error={error} />;
  const ulang = Math.max(...data.penyimpanan.map((r) => r.replication));
  const st = Object.fromEntries(data.penyimpanan.filter((r) => r.replication === ulang).map((r) => [r.format, r]));
  const nasional = data.pipeline.find((p) => p.case.startsWith("national"));
  const join = data.join.at(-1);
  const baris = (f) => FORMAT.map(([k, label]) => ({ label, nilai: f(st[k]), utama: k === "parquet_snappy" }));
  return (
    <article className="halaman">
      <h1>
        Parquet {angka(st.csv.bytes / st.parquet_snappy.bytes, 1)} kali lebih kecil dan{" "}
        {angka(st.csv.q1_agg_province_s / st.parquet_snappy.q1_agg_province_s)} kali lebih cepat daripada CSV
      </h1>
      <p>
        Diukur pada {angka(st.csv.rows)} baris, yaitu tabel masjid nasional yang digandakan {ulang} kali, di Google Colab gratis (2 vCPU).
      </p>
      <Batang judul="Ukuran di disk (MB)" format={(v) => angka(v, 1)} rows={baris((r) => r.bytes / 1e6)} />
      <Pilihan
        label="Kueri"
        value={q}
        onChange={setQ}
        options={[
          ["q1_agg_province_s", "Hitung per provinsi"],
          ["q2_one_province_s", "Satu provinsi"],
          ["q3_lookup20_s", "Cari 20 masjid"],
        ]}
      />
      <Batang judul="Waktu kueri (detik)" format={(v) => angka(v, 2)} rows={baris((r) => r[q])} />
      <p>
        Partisi per H3 res 5 justru lambat karena menghasilkan {angka(st.parquet_h3r5.files)} file kecil. Spark menghabiskan waktu untuk
        membuka file, bukan membaca data.
      </p>

      <h2>Skala nasional selesai dalam {angka(nasional.seconds)} detik</h2>
      <Batang
        judul="Waktu graf + 2SFCA (detik)"
        format={(v) => angka(v, 1)}
        rows={data.pipeline.map((p) => ({
          label: `${angka(p.masjid)} masjid, ${angka(p.cells)} sel`,
          nilai: p.seconds,
          utama: p === nasional,
        }))}
      />
      <p>
        Join spasial memakai k-ring H3 selesai dalam {angka(join.h3_kring_s, 2)} detik untuk {angka(join.mosques)} masjid. Cross join
        biasa butuh {angka(join.naive_s, 1)} detik dengan pasangan hasil yang sama, {angka(join.pairs_kring)}.
      </p>
    </article>
  );
}
