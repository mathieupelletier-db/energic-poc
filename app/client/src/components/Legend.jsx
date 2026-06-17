export default function Legend() {
  const items = [["#2ca25f", "Risque faible"], ["#fec44f", "Risque moyen"], ["#de2d26", "Risque élevé"]];
  return (
    <div style={{ position: "absolute", bottom: 16, left: 16, background: "#fff", padding: 12, borderRadius: 8, font: "13px sans-serif" }}>
      <b>Score de risque</b>
      {items.map(([c, l]) => (
        <div key={l} style={{ display: "flex", alignItems: "center", gap: 6 }}>
          <span style={{ width: 14, height: 4, background: c, display: "inline-block" }} /> {l}
        </div>
      ))}
    </div>
  );
}
