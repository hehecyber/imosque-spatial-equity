import { useEffect, useState } from "react";
import Peta from "./Peta.jsx";
import { Benchmark, Metode, Validasi } from "./Analisis.jsx";

const HALAMAN = { peta: ["Peta", Peta], metode: ["Metode", Metode], validasi: ["Validasi", Validasi], benchmark: ["Benchmark", Benchmark] };
const dariHash = () => (location.hash.slice(1) in HALAMAN ? location.hash.slice(1) : "peta");

export default function App() {
  const [hal, setHal] = useState(dariHash);
  useEffect(() => {
    const f = () => setHal(dariHash());
    addEventListener("hashchange", f);
    return () => removeEventListener("hashchange", f);
  }, []);
  const Isi = HALAMAN[hal][1];
  return (
    <>
      <header>
        <a className="merek" href="#peta">
          iMosque Spatial Equity
        </a>
        <nav aria-label="Halaman">
          {Object.entries(HALAMAN).map(([k, [nama]]) => (
            <a key={k} href={`#${k}`} aria-current={k === hal ? "page" : undefined}>
              {nama}
            </a>
          ))}
        </nav>
        <span className="kelompok">Kelompok 4, Universitas Nusa Mandiri</span>
      </header>
      <main key={hal}>
        <Isi />
      </main>
    </>
  );
}
