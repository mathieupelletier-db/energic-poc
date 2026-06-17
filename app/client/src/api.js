export async function fetchLayer(layer, bbox, filters = {}) {
  const p = new URLSearchParams({ ...bbox, ...clean(filters) });
  const res = await fetch(`/api/${layer}?${p}`);
  if (!res.ok) throw new Error(`${layer}: ${res.status}`);
  return res.json();
}
function clean(o) {
  return Object.fromEntries(Object.entries(o).filter(([, v]) => v !== null && v !== undefined && v !== false));
}
