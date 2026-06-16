export default function Filters({ filters, onChange }) {
  return (
    <div style={{ position: "absolute", top: 16, right: 16, background: "#fff", padding: 12, borderRadius: 8, font: "13px sans-serif" }}>
      <b>Filtres</b>
      <label style={{ display: "block" }}>
        Score min: {filters.score_min ?? 0}
        <input type="range" min="0" max="100" value={filters.score_min ?? 0}
               onChange={(e) => onChange({ ...filters, score_min: Number(e.target.value) })} />
      </label>
      <label style={{ display: "block" }}>
        <input type="checkbox" checked={!!filters.fiable}
               onChange={(e) => onChange({ ...filters, fiable: e.target.checked })} /> Lectures fiables seulement
      </label>
      <label style={{ display: "block" }}>
        <input type="checkbox" checked={!!filters.dans_rayon}
               onChange={(e) => onChange({ ...filters, dans_rayon: e.target.checked })} /> Dans le rayon conduite
      </label>
    </div>
  );
}
