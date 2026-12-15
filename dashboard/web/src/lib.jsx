import { useEffect, useState } from "react";

const nf = (d) => new Intl.NumberFormat("id-ID", { minimumFractionDigits: d, maximumFractionDigits: d });
export const angka = (v, d = 0) => nf(d).format(v);
export const persen = (v, d = 1) => `${angka(v * 100, d)}%`;
export const juta = (v) => `${angka(v / 1e6, 1)} juta`;

export function useApi(path) {
  const [state, setState] = useState({ data: null, error: null });
  useEffect(() => {
    const ctl = new AbortController();
    fetch(path, { signal: ctl.signal })
      .then((r) => (r.ok ? r.json() : Promise.reject(new Error(`${path} membalas ${r.status}`))))
      .then((data) => setState({ data, error: null }))
      .catch((error) => error.name !== "AbortError" && setState({ data: null, error }));
    return () => ctl.abort();
  }, [path]);
  return state;
}

export function Status({ error }) {
  return error ? (
    <p className="status" role="alert">
      Data tidak bisa dimuat ({error.message}). Pastikan server API berjalan, lalu muat ulang halaman.
    </p>
  ) : (
    <p className="status">Memuat data…</p>
  );
}

/** Horizontal bars, every bar directly labelled. `utama` marks the one the text talks about. */
export function Batang({ judul, rows, format, max }) {
  const top = max ?? Math.max(...rows.map((r) => r.nilai));
  return (
    <table className="batang">
      <caption>{judul}</caption>
      <tbody>
        {rows.map((r) => (
          <tr key={r.label} className={r.utama ? "utama" : ""}>
            <th scope="row">{r.label}</th>
            <td className="jalur">
              <span style={{ width: `${(r.nilai / top) * 100}%` }} />
            </td>
            <td className="nilai">{format(r.nilai)}</td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}

export function Pilihan({ label, value, options, onChange }) {
  return (
    <fieldset className="pilihan">
      <legend>{label}</legend>
      {options.map(([v, text]) => (
        <label key={v}>
          <input type="radio" name={label} checked={v === value} onChange={() => onChange(v)} />
          <span>{text}</span>
        </label>
      ))}
    </fieldset>
  );
}
