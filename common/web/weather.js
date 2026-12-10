(function () {
  "use strict";
  const { el, $, replace } = WM;
  let state = null;

  $("#brand-mark").appendChild(WM.svg(WM.icons.drop));

  function fmt(value) { return value == null ? "—" : Number(value).toFixed(1); }

  function weatherChip(c) {
    if (c.bad == null) return el("span", { class: "chip", text: c.error ? "unknown" : "checking…" });
    return el("span", { class: "chip " + (c.bad ? "s-LEAK" : "s-AVAILABLE"), text: c.bad ? "ALERT: " + c.reason : "OK" });
  }

  async function post(path, body) {
    $("#form-error").textContent = "";
    try {
      await WM.api(path, { method: "POST", body });
      return true;
    } catch (error) {
      $("#form-error").textContent = error.message;
      return false;
    }
  }

  function render(s) {
    state = s;
    const central = s.central || {};
    const chip = $("#central-chip");
    chip.textContent = central.reachable === true ? "API_Central: connected" : central.reachable === false ? "API_Central: unreachable" : "API_Central: checking";
    chip.className = "chip " + (central.reachable === true ? "s-AVAILABLE" : central.reachable === false ? "s-LEAK" : "");
    const banners = [];
    if (central.reachable === false) {
      banners.push(el("div", { class: "banner bad" }, el("div", {},
        el("div", { class: "title", text: "Unable to connect to API_Central." }),
        el("div", { class: "body", text: central.message + (central.since ? " (since " + WM.time(central.since) + ")" : "") }))));
    }
    const ow = s.openweather || {};
    if (ow.ok === false) {
      banners.push(el("div", { class: "banner bad" }, el("div", {},
        el("div", { class: "title", text: ow.message || "Unable to access the weather. Connection to OpenWeather not available." }),
        el("div", { class: "body", text: (ow.error || "") + " — the last known weather and any active alerts are kept; retrying every cycle." }))));
    }
    (s.file_problems || []).forEach((p) => banners.push(el("div", { class: "banner warn" }, el("div", {},
      el("div", { class: "title", text: "Cities file: line skipped" }), el("div", { class: "body", text: p })))));
    replace($("#banners"), ...banners);

    const cities = s.cities || [];
    const alerts = cities.filter((c) => c.alert_in_central).length;
    replace($("#stats"),
      el("div", { class: "stat" }, el("div", { class: "label", text: "Cities" }), el("div", { class: "value", text: String(cities.length) })),
      el("div", { class: "stat" }, el("div", { class: "label", text: "Active alerts" }), el("div", { class: "value", text: String(alerts) })),
      el("div", { class: "stat" }, el("div", { class: "label", text: "Check every" }), el("div", { class: "value", text: s.interval_seconds + " s" })),
      el("div", { class: "stat" }, el("div", { class: "label", text: "Cycles" }), el("div", { class: "value", text: String(s.cycles) })));

    $("#city-count").textContent = cities.length;
    $("#city-empty").hidden = cities.length > 0;
    $("#updated").textContent = s.last_cycle ? "last check " + WM.time(s.last_cycle) : "";
    $("#file-note").textContent = "Cities file: " + s.cities_file + " (edit it at any time; changes are picked up on the next check).";
    replace($("#city-rows"), ...cities.map((c) => {
      const stations = (central.alerts || {})[c.city] || [];
      return el("tr", {},
        el("td", { class: "mono", text: c.city }),
        el("td", { text: fmt(c.temperature_c) }),
        el("td", { text: c.error ? c.error : (c.conditions || "—") }),
        el("td", {}, weatherChip(c)),
        el("td", { text: c.alert_in_central ? "active" + (stations.length ? " → " + stations.join(", ") : " (no station there)") : "—" }),
        el("td", { text: WM.time(c.checked_at) }),
        el("td", {},
          el("button", { class: "btn sm", text: "Change", onclick: async () => {
            const next = window.prompt("Replace " + c.city + " with:", c.city);
            if (next && next.trim() && next.trim() !== c.city) await post("api/cities/change", { old: c.city, city: next.trim() });
          } }),
          " ",
          el("button", { class: "btn sm danger", text: "Remove", onclick: async () => {
            const ok = await WM.confirm({ title: "Remove " + c.city + "?", message: "WM_W stops checking it and cancels its alert in Central.", confirmText: "Remove", danger: true });
            if (ok) await post("api/cities/remove", { city: c.city });
          } })));
    }));
  }

  $("#add-form").addEventListener("submit", async (event) => {
    event.preventDefault();
    const city = $("#add-city").value.trim();
    if (city && await post("api/cities/add", { city })) $("#add-city").value = "";
  });

  const addEvents = WM.eventTable({ body: $("#event-rows"), filter: $("#event-filter"), empty: $("#event-empty") });
  WM.stream({ path: "stream", onState: render, onEvents: addEvents });
  WM.api("api/state").then(render).catch(() => {});
})();
