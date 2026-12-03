// fleet-stream live map. Data from the server is only ever inserted with textContent, never innerHTML:
// a vehicle ID or fence name containing markup must not run.
"use strict";

const NAIROBI = [-1.2864, 36.8172];
const MAX_ALERTS = 100;
const FRESHNESS_WINDOW = 2000; // samples kept for the rolling p95

const map = L.map("map", { preferCanvas: true }).setView(NAIROBI, 12); // one canvas for all markers
L.tileLayer("https://tile.openstreetmap.org/{z}/{x}/{y}.png", {
  maxZoom: 19,
  attribution: '&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a> contributors',
}).addTo(map);

const $ = (id) => document.getElementById(id);
const vehicles = new Map(); // id -> {marker, ts, data}
const seenAlerts = new Set();
const fenceLayers = new Map(); // geofence id -> layer
let samples = []; // freshness samples waiting to be sent
let recent = []; // rolling window for the on-page p95
let frames = 0;

// --- geofences ---------------------------------------------------------------------------------
const fenceStyle = { color: "#2f6fde", weight: 2, fillOpacity: 0.08 };
fetch("/api/geofences")
  .then((r) => r.json())
  .then((gj) => {
    L.geoJSON(gj, {
      style: fenceStyle,
      onEachFeature: (f, layer) => {
        fenceLayers.set(f.properties.id, layer);
        const label = document.createElement("span");
        label.textContent = f.properties.name;
        layer.bindTooltip(label);
      },
    }).addTo(map);
  })
  .catch((e) => console.error("geofences", e));

function flashFence(id, kind) {
  const layer = fenceLayers.get(id);
  if (!layer) return;
  layer.setStyle({ color: kind === "enter" ? "#1a7f37" : "#b35900", weight: 4, fillOpacity: 0.25 });
  setTimeout(() => layer.setStyle(fenceStyle), 1500);
}

// --- vehicles ----------------------------------------------------------------------------------
function popupFor(id, v) {
  const el = document.createElement("div");
  const title = document.createElement("strong");
  title.textContent = id;
  const speed = document.createElement("div");
  speed.textContent = `Speed: ${v.speed_kph ?? "?"} km/h`;
  const when = document.createElement("div");
  when.textContent = `Updated: ${new Date(v.recorded_at).toLocaleTimeString()}`;
  el.append(title, speed, when);
  return el;
}

// upsert applies a position only if it's newer than what the marker shows. Returns true if applied.
function upsert(v) {
  const ts = Date.parse(v.recorded_at);
  if (Number.isNaN(ts)) return false;
  const cur = vehicles.get(v.id);
  if (cur && ts <= cur.ts) return false; // stale: an older update arriving after a newer snapshot
  const moving = (v.speed_kph ?? 0) > 5;
  if (cur) {
    cur.marker.setLatLng([v.lat, v.lon]);
    cur.marker.setStyle({ fillColor: moving ? "#2f6fde" : "#8a94a3" });
    cur.ts = ts;
    cur.data = v;
  } else {
    const marker = L.circleMarker([v.lat, v.lon], {
      radius: 4, weight: 1, color: "#ffffff", fillColor: moving ? "#2f6fde" : "#8a94a3", fillOpacity: 0.9,
    }).addTo(map);
    const entry = { marker, ts, data: v };
    marker.bindPopup(() => popupFor(v.id, entry.data));
    vehicles.set(v.id, entry);
  }
  return true;
}

// --- alerts ------------------------------------------------------------------------------------
function addAlert(a) {
  if (seenAlerts.has(a.alert_id)) return; // the outbox can publish an alert twice
  seenAlerts.add(a.alert_id);
  const li = document.createElement("li");
  li.className = a.kind === "enter" ? "enter" : "exit";
  const kind = document.createElement("span");
  kind.className = "kind";
  kind.textContent = a.kind === "enter" ? "Entered" : "Left";
  const text = document.createElement("span");
  text.textContent = `${a.geofence_name || a.geofence_id}: ${a.vehicle_id}`;
  const time = document.createElement("span");
  time.className = "time";
  time.textContent = new Date(a.recorded_at).toLocaleTimeString();
  li.append(kind, text, time);
  const list = $("alerts");
  list.prepend(li);
  while (list.children.length > MAX_ALERTS) list.lastChild.remove();
}

fetch("/api/alerts")
  .then((r) => r.json())
  .then((alerts) => alerts.reverse().forEach(addAlert)) // oldest first, so the newest ends on top
  .catch((e) => console.error("alerts", e));

// --- freshness -----------------------------------------------------------------------
// Freshness ends when the update is drawn, so it's measured here, after the next animation frame.
// Only valid because the simulator and this browser share a clock (same machine).
function measure(timestamps) {
  if (document.visibilityState !== "visible" || timestamps.length === 0) return;
  requestAnimationFrame(() => {
    const now = Date.now();
    for (const ts of timestamps) {
      const s = (now - ts) / 1000;
      if (s >= 0 && s <= 600) {
        samples.push(s);
        recent.push(s);
      }
    }
    if (recent.length > FRESHNESS_WINDOW) recent = recent.slice(-FRESHNESS_WINDOW);
  });
}

function p95(xs) {
  if (xs.length === 0) return null;
  const sorted = [...xs].sort((a, b) => a - b);
  return sorted[Math.min(sorted.length - 1, Math.floor(sorted.length * 0.95))];
}

setInterval(() => {
  const p = p95(recent);
  $("st-fresh").textContent = p === null ? "–" : `${p.toFixed(2)} s`;
  $("st-fps").textContent = (frames / 5).toFixed(1);
  frames = 0;
  if (samples.length === 0 || document.visibilityState !== "visible") {
    samples = [];
    return;
  }
  const batch = samples.slice(0, 5000);
  samples = [];
  fetch("/api/freshness", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(batch) })
    .catch(() => {});
}, 5000);

// --- the live feed -----------------------------------------------------------------------------
let backoff = 1000;

function connect() {
  const proto = location.protocol === "https:" ? "wss:" : "ws:";
  const ws = new WebSocket(`${proto}//${location.host}/ws`);

  ws.onopen = () => {
    backoff = 1000;
    $("banner").hidden = true;
    $("st-conn").textContent = "live";
  };

  ws.onmessage = (ev) => {
    const msg = JSON.parse(ev.data);
    frames++;
    if (msg.type === "snapshot" || msg.type === "positions") {
      const applied = [];
      for (const v of msg.vehicles || []) {
        if (upsert(v) && msg.type === "positions") applied.push(Date.parse(v.recorded_at));
      }
      $("st-vehicles").textContent = vehicles.size;
      measure(applied);
    } else if (msg.type === "alerts") {
      for (const a of msg.alerts || []) { // oldest first, so the newest ends on top
        addAlert(a);
        flashFence(a.geofence_id, a.kind);
      }
    }
  };

  ws.onclose = () => {
    $("banner").hidden = false;
    $("st-conn").textContent = "reconnecting";
    setTimeout(connect, backoff);
    backoff = Math.min(backoff * 2, 30000); // 1 s, 2 s, 4 s … capped at 30 s
  };
}

connect();
