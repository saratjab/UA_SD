(function () {
  "use strict";
  const { el, $, replace } = WM;

  $("#brand-mark").appendChild(WM.svg(["M3 12h4l3-8 4 16 3-8h4"]));
  $("#station-sub").textContent = "Station " + (WM.config.wsId || "?");

  function kv(container, rows) {
    replace(container, rows.flatMap(([k, v, cls]) => [el("dt", { text: k }), el("dd", { class: cls || "", text: v })]));
  }
  function banner(kind, title, body) {
    return el("div", { class: "banner " + kind }, el("div", {}, el("div", { class: "title", text: title }), el("div", { class: "body", text: body })));
  }

  function render(s) {
    const engineUp = s.engine.connected;
    const last = s.last_health;
    const healthy = engineUp && last && last.ok;
    const central = s.central.connected;

    const reg = s.registration || {};
    const banners = [];
    if (reg.registered === false) banners.push(banner("bad", "Station not registered", "This station has no WM_Registry credential, so WM_Central will not accept it. Use \"Register\" below (or menu option 1)."));
    else if (central === false && reg.last_auth_failure === "keys_revoked") banners.push(banner("bad", "WM_Central restored (revoked) this station's keys", "The station is offline. Press \"Authenticate with Central\" (menu option 3) to authenticate again and receive a new encryption key."));
    else if (central === false && ["bad_proof", "not_registered"].includes(reg.last_auth_failure)) banners.push(banner("bad", "WM_Central rejected the credential", "Reason: " + reg.last_auth_failure + ". Register again (the key may have been revoked), then authenticate."));
    else if (central === false) banners.push(banner("bad", "Unable to connect to WM_Central", "This Monitor lost WM_Central" + (s.central.down_since ? " at " + WM.time(s.central.down_since) : "") + " and keeps retrying every second. A running irrigation continues until it ends; the Engine refuses new waterings until Central is back."));
    if (!engineUp) banners.push(banner("warn", "Engine not connected", "Waiting for WM_WS_E to connect. Central is told the station is faulted while no Engine is supervised."));
    else if (last && !last.ok) banners.push(banner("bad", "Engine reported a fault", (last.fault ? WM.reason(last.fault) + ": " : "") + (last.detail || "health check failed")));
    replace($("#banners"), banners);

    WM.chain($("#chain"), [
      { icon: "E", name: "Engine (WM_WS_E)", state: !engineUp ? "not connected" : healthy ? "healthy" : "fault",
        },
      { icon: "M", name: "Monitor " + s.ws_id, state: s.location || "—", self: true,
        link: { ok: engineUp ? healthy : false, tag: "health checks" } },
      { icon: "C", name: "Central", state: central === true ? "registered" : central === false ? "unreachable" : "connecting",
        link: { ok: central, tag: "socket " + s.central_address } },
    ]);

    replace($("#heartbeat"), s.health.map((h) => el("i", { class: h.ok ? "ok" : "bad", title: "#" + h.sequence + " " + (h.ok ? "OK" : "KO") + " at " + WM.time(h.time) })));
    replace($("#health-chip"), !engineUp ? WM.chip("DISCONNECTED", "No Engine") : healthy ? el("span", { class: "chip ok", text: "OK" }) : el("span", { class: "chip bad", text: "KO" }));
    $("#health-sub").textContent = s.health.length ? "last " + s.health.length + " checks, every " + s.health_interval + " s" : "no checks yet";
    kv($("#health-kv"), [
      ["Engine session", engineUp ? "connected since " + WM.time(s.engine.since) : s.engine.since ? "lost at " + WM.time(s.engine.since) : "never connected"],
      ["Last check", last ? "#" + last.sequence + " · " + (last.ok ? "OK" : "KO") + " · " + WM.ago(last.time) : "—"],
      ["Timeout", s.health_timeout + " s"],
      ["Listening for Engine", "port " + s.engine_port, "mono"],
    ]);
    replace($("#fault"), s.fault_active ? el("div", { class: "fault", text: "Fault reported to Central" + (last && last.fault ? ": " + WM.reason(last.fault) : "") + ". It is cleared once the Engine answers OK again." }) : null);

    replace($("#central-chip"), central === true ? el("span", { class: "chip ok", text: "Registered" }) : central === false ? el("span", { class: "chip bad", text: "Unreachable" }) : WM.chip("PENDING", "Connecting"));
    kv($("#central-kv"), [
      ["Central address", s.central_address, "mono"],
      ["Station", s.ws_id + (s.location ? " · " + s.location : "")],
      ["Last check", s.central.checked_at ? WM.ago(s.central.checked_at) : "—"],
      ["Session", "#" + (s.central.session || 0)],
      ["Engine told", central === false ? "Central unreachable — no new starts" : "Central reachable"],
    ]);
    WM.outages($("#outages"), s.central.outages, central === false ? s.central.down_since : null);

    replace($("#registry-chip"), reg.registered ? el("span", { class: "chip ok", text: "Registered" }) : el("span", { class: "chip bad", text: "Not registered" }));
    kv($("#registry-kv"), [
      ["WM_Registry", reg.registry_url || "not configured", "mono"],
      ["Location", reg.location || "—"],
      ["Registered at", reg.registered_at ? WM.time(reg.registered_at) : "—"],
      ["Authenticated with Central", reg.authenticated ? "yes (challenge-response over TLS)" : "no" + (reg.last_auth_failure ? " · " + reg.last_auth_failure : "")],
      ["Encryption key", reg.key_version ? "AES-256-GCM v" + reg.key_version + " (from Central, memory only)" : "none"],
      ["Engine key", reg.engine_key_version ? "v" + reg.engine_key_version + (reg.engine_key_version === reg.key_version ? " · in sync" : " · updating") : "none"],
      ["Credential file", reg.credential_file || "—", "mono"],
    ]);
    $("#registry-register").disabled = !reg.registry_url;
    $("#registry-unregister").disabled = !reg.registered;
  }

  async function action(button, path, okText) {
    button.disabled = true;
    try {
      const result = await WM.api(path, { method: "POST", body: {} });
      if (result && result.ok === false) WM.toast("Not done", "bad", result.error || "");
      else WM.toast(okText, "ok", result && result.authenticated === false ? "registered, but Central did not accept the session yet" : "");
    } catch (error) {
      WM.toast("Request failed", "bad", error.message);
    } finally {
      button.disabled = false;
    }
  }
  $("#registry-register").addEventListener("click", (e) => action(e.currentTarget, "api/registry/register", "Registered with WM_Registry"));
  $("#central-authenticate").addEventListener("click", (e) => action(e.currentTarget, "api/central/authenticate", "Authenticated with WM_Central"));
  $("#registry-unregister").addEventListener("click", async (e) => {
    const button = e.currentTarget;
    const yes = await WM.confirm({ title: "Unregister this station?", message: "The credential is deleted and WM_Central drops the station. It must register again to come back online.", confirmText: "Unregister", danger: true });
    if (yes) action(button, "api/registry/unregister", "Unregistered");
  });

  WM.stream({
    path: WM.config.streamPath || "stream",
    onState: render,
    onEvents: WM.eventTable({ body: $("#event-rows"), filter: $("#event-filter"), empty: $("#event-empty") }),
  });
})();
