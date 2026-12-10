const $ = (id) => document.getElementById(id);
let refreshInFlight = false;

function cell(row, text, className) {
  const td = document.createElement("td");
  td.textContent = text;
  if (className) td.className = className;
  row.appendChild(td);
}

async function refresh() {
  if (refreshInFlight) return;
  refreshInFlight = true;
  const button = $("refresh-button");
  button.disabled = true;
  try {
    const response = await fetch("/api/v1/status", { cache: "no-store" });
    if (!response.ok) throw new Error("status request failed");
    const status = await response.json();
    const state = status.ready ? "ready" : "unready";
    $("health-overview").dataset.state = state;
    $("ready").textContent = status.ready ? "Ready" : "Not ready";
    $("health-detail").textContent = status.ready
      ? "Proxy is serving its active configuration."
      : "Proxy is waiting for a valid configuration to become active.";
    $("generation").textContent = status.generation;
    $("active").textContent = status.connections.active;
    $("accepted").textContent = status.connections.accepted;
    $("refused").textContent = status.connections.refused;
    $("last-updated").textContent = `Updated ${new Date().toLocaleTimeString()}`;
    if (status.rejected) {
      $("rejection").textContent = `${status.rejected.error} (generation ${status.rejected.generation ?? "?"})`;
    } else {
      $("rejection").textContent = "";
    }
    $("rejection-panel").hidden = !status.rejected;
    $("route-count").textContent = `${status.routes.length} ${status.routes.length === 1 ? "route" : "routes"}`;
    $("endpoint-count").textContent = `${status.endpoints.length} ${status.endpoints.length === 1 ? "endpoint" : "endpoints"}`;
    $("routes").replaceChildren(...(status.routes.length ? status.routes : [null]).map((route) => {
      if (!route) return emptyRow(3, "No routes configured.");
      const row = document.createElement("tr");
      cell(row, route.listener);
      cell(row, route.host);
      cell(row, route.path_prefix ?? route.path_exact ?? "");
      return row;
    }));
    $("endpoints").replaceChildren(...(status.endpoints.length ? status.endpoints : [null]).map((endpoint) => {
      if (!endpoint) return emptyRow(3, "No backend endpoints configured.");
      const row = document.createElement("tr");
      cell(row, endpoint.group);
      cell(row, endpoint.endpoint);
      const stateCell = document.createElement("td");
      const state = document.createElement("span");
      state.className = `endpoint-state ${endpoint.eligible ? "is-eligible" : "is-ineligible"}`;
      state.textContent = endpoint.eligible ? "Eligible" : "Unhealthy";
      stateCell.appendChild(state);
      row.appendChild(stateCell);
      return row;
    }));
  } catch {
    $("health-overview").dataset.state = "unreachable";
    $("ready").textContent = "Unreachable";
    $("health-detail").textContent = "Could not reach the local status API. Check the admin listener.";
    $("rejection-panel").hidden = true;
    $("generation").textContent = "—";
    $("active").textContent = "—";
    $("accepted").textContent = "—";
    $("refused").textContent = "—";
    $("last-updated").textContent = "Status unavailable";
    $("route-count").textContent = "—";
    $("endpoint-count").textContent = "—";
    $("routes").replaceChildren(emptyRow(3, "Route data unavailable."));
    $("endpoints").replaceChildren(emptyRow(3, "Backend data unavailable."));
  } finally {
    refreshInFlight = false;
    button.disabled = false;
  }
}

function emptyRow(columns, message) {
  const row = document.createElement("tr");
  const cell = document.createElement("td");
  cell.colSpan = columns;
  cell.className = "empty-cell";
  cell.textContent = message;
  row.appendChild(cell);
  return row;
}

$("refresh-button").addEventListener("click", refresh);
refresh();
setInterval(() => {
  if (!document.hidden) refresh();
}, 5000);
