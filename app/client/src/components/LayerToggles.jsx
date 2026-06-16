export default function LayerToggles({ visible, onToggle }) {
  const layers = ["pipes", "methane", "events", "leaks", "works"];
  return (
    <div style={{ position: "absolute", top: 16, left: 16, background: "#fff", padding: 12, borderRadius: 8, font: "13px sans-serif" }}>
      <b>Couches</b>
      {layers.map((l) => (
        <label key={l} style={{ display: "block" }}>
          <input type="checkbox" checked={!!visible[l]} onChange={() => onToggle(l)} /> {l}
        </label>
      ))}
    </div>
  );
}
