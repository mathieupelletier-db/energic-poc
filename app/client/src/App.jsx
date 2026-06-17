import { useEffect, useRef, useState } from "react";
import maplibregl from "maplibre-gl";
import { fetchLayer } from "./api";
import LayerToggles from "./components/LayerToggles";
import Filters from "./components/Filters";
import Legend from "./components/Legend";

const BBOX = { min_lon: -74.0, min_lat: 45.3, max_lon: -73.3, max_lat: 45.8 };
const RISK_COLOR = ["match", ["get", "niveau"], "eleve", "#de2d26", "moyen", "#fec44f", "#2ca25f"];

export default function App() {
  const ref = useRef(null);
  const map = useRef(null);
  const [visible, setVisible] = useState({ pipes: true, methane: true, leaks: true });
  const [filters, setFilters] = useState({ score_min: 0, fiable: false, dans_rayon: false });

  useEffect(() => {
    map.current = new maplibregl.Map({
      container: ref.current,
      style: "https://basemaps.cartocdn.com/gl/positron-gl-style/style.json",
      center: [-73.65, 45.55], zoom: 10,
    });
    map.current.on("load", () => refresh());
  }, []);

  useEffect(() => { if (map.current?.isStyleLoaded()) refresh(); }, [visible, filters]);

  async function refresh() {
    for (const layer of ["pipes", "methane", "events", "leaks", "works"]) {
      const srcId = `src-${layer}`;
      if (!visible[layer]) { removeLayer(layer); continue; }
      const data = await fetchLayer(layer, BBOX, layer === "methane" ? filters : layer === "pipes" ? { score_min: filters.score_min } : {});
      if (map.current.getSource(srcId)) { map.current.getSource(srcId).setData(data); continue; }
      map.current.addSource(srcId, { type: "geojson", data });
      addLayer(layer, srcId);
    }
  }

  function addLayer(layer, srcId) {
    if (layer === "pipes") {
      map.current.addLayer({ id: `lyr-${layer}`, type: "line", source: srcId,
        paint: { "line-color": RISK_COLOR, "line-width": 3 } });
    } else {
      const color = { methane: "#1f78b4", events: "#6a3d9a", leaks: "#e31a1c", works: "#ff7f00" }[layer];
      map.current.addLayer({ id: `lyr-${layer}`, type: "circle", source: srcId,
        paint: { "circle-radius": layer === "methane" ? ["interpolate", ["linear"], ["get", "conc_max"], 0, 3, 100, 10] : 5,
                 "circle-color": color,
                 "circle-stroke-color": "#fff", "circle-stroke-width": 1,
                 "circle-opacity": layer === "methane" ? ["case", ["get", "fiable"], 0.9, 0.3] : 0.9 } });
    }
    map.current.on("click", `lyr-${layer}`, (e) => {
      const p = e.features[0].properties;
      new maplibregl.Popup().setLngLat(e.lngLat)
        .setHTML(`<pre style="margin:0">${JSON.stringify(p, null, 1)}</pre>`).addTo(map.current);
    });
  }

  function removeLayer(layer) {
    if (map.current.getLayer(`lyr-${layer}`)) map.current.removeLayer(`lyr-${layer}`);
    if (map.current.getSource(`src-${layer}`)) map.current.removeSource(`src-${layer}`);
  }

  return (
    <div style={{ height: "100%" }}>
      <div ref={ref} style={{ height: "100%" }} />
      <LayerToggles visible={visible} onToggle={(l) => setVisible({ ...visible, [l]: !visible[l] })} />
      <Filters filters={filters} onChange={setFilters} />
      <Legend />
    </div>
  );
}
