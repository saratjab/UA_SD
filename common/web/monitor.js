(function () {
  "use strict";
  const { el, $, replace } = WM;
  const wsId = WM.config.wsId || "?";

  $("#brand-mark").appendChild(WM.svg(["M3 12h4l3-8 4 16 3-8h4"]));
  $("#station-sub").textContent = "Station " + wsId;
  $("#register-ws").textContent = wsId;

  function kv(container, rows) {
    replace(container, rows.flatMap(([k, v, cls]) => [el("dt", { text: k }), el("dd", { class: cls || "", text: v })]));
  }
  function banner(kind, title, body) {
    return el("div", { class: "banner " + kind }, el("div", {}, el("div", { class: "title", text: title }), el("div", { class: "body", text: body })));
  }
  const chip = (cls, text) => el("span", { class: "chip " + cls, text });

  let lastRegistered = null;
  let lastAuthKey = null;
  let locationEdited = false;
  let registerPrefilled = false;
  let authTab = "register";
  let lastReg = {};

  function showTab(tab) {
    authTab = tab;
    $("#tab-register").setAttribute("aria-pressed", String(tab === "register"));
    $("#tab-login").setAttribute("aria-pressed", String(tab === "login"));
    $("#register-pane").hidden = tab !== "register";
    $("#login-pane").hidden = tab !== "login";
  }
  $("#tab-register").addEventListener("click", () => showTab("register"));
  $("#tab-login").addEventListener("click", () => showTab("login"));
  $("#goto-login").addEventListener("click", () => showTab("login"));

  function renderAuth(s, reg) {
    const registered = Boolean(reg.registered);
    const key = registered ? "login" : "register";
    if (key !== lastAuthKey) { showTab(key); lastAuthKey = key; }
    $("#register-form").hidden = registered;
    $("#register-done").hidden = !registered;
    $("#register-done-location").textContent = registered && reg.location ? " at " + reg.location : "";
    if (!registered) renderRegister(s, reg);
    else kv($("#register-meta"), [
      ["WM_Registry", reg.registry_url || "not configured", "mono"],
      ["WM_Central", s.central_address, "mono"],
      ["Engine", s.engine.connected ? "connected" : "waiting for WM_WS_E on port " + s.engine_port],
    ]);

    const token = reg.token || {};
    const needsToken = registered && (token.state === "EXPIRED" || token.state === "NONE" || !token.state);
    $("#login-submit").disabled = !registered;
    $("#login-token").hidden = !needsToken;
    $("#login-token").disabled = !reg.registry_url;
    $("#login-lead").textContent = registered
      ? "Log in authenticates the station with WM_Central over the TLS socket (challenge-response with the credential from WM_Registry) and receives the station's encryption key."
      : "Register this station first: WM_Central rejects stations that are not registered in WM_Registry.";
    kv($("#login-kv"), registered ? [
      ["Station ID", s.ws_id, "mono"],
      ["Location", s.location || "—"],
      ["WM_Central", s.central_address, "mono"],
      ["Auth token", tokenText(token), "mono token-left"],
    ] : []);
    lastToken = registered ? token : null;
  }

  function renderRegister(s, reg) {
    if (!registerPrefilled || !$("#register-location").value) {
      $("#register-location").value = reg.location || "";
      registerPrefilled = true;
    }
    const tokenSet = reg.enrollment_token_configured;
    $("#register-token").required = !tokenSet;
    $("#register-token").placeholder = tokenSet ? "Optional: already configured on this station" : "Required";
    $("#register-token-hint").textContent = tokenSet
      ? "This station already has REGISTRY_ENROLLMENT_TOKEN configured, so you can leave this empty."
      : "Given by the WaterManagement administrator (REGISTRY_ENROLLMENT_TOKEN).";
    $("#register-submit").disabled = !reg.registry_url;
    if (!reg.registry_url) $("#register-error").textContent = "WM_Registry is not configured: start the Monitor with --registry-url (or REGISTRY_URL).";
    kv($("#register-meta"), [
      ["Station ID", wsId + " (from the start command)", "mono"],
      ["WM_Registry", reg.registry_url || "not configured", "mono"],
      ["WM_Central", s.central_address, "mono"],
      ["Engine", s.engine.connected ? "connected" : "waiting for WM_WS_E on port " + s.engine_port],
    ]);
  }

  $("#register-form").addEventListener("submit", async (event) => {
    event.preventDefault();
    const button = $("#register-submit");
    $("#register-error").textContent = "";
    button.disabled = true;
    button.textContent = "Registering…";
    try {
      const result = await WM.api("api/registry/register", {
        method: "POST",
        body: { location: $("#register-location").value.trim(), enrollment_token: $("#register-token").value },
      });
      if (result && result.ok === false) {
        $("#register-error").textContent = describeError(result.error);
        return;
      }
      $("#register-token").value = "";
      $("#login-error").textContent = "";
      showTab("login");
      WM.toast("Station registered", "ok", "WM_Registry issued a token. Now log in to WM_Central.");
    } catch (error) {
      $("#register-error").textContent = describeError(error.message);
    } finally {
      button.disabled = false;
      button.textContent = "Register station";
    }
  });

  function describeError(error) {
    const text = String(error || "");
    if (text === "enrollment token required") return "Enter the enrollment token.";
    if (text === "wrong enrollment token") return "Wrong enrollment token.";
    if (text.startsWith("WM_Registry is not responding")) return text;
    if (text.startsWith("WM_Registry unreachable")) return "WM_Registry is not responding. (" + text + ")";
    if (text === "component unreachable") return "This Monitor is not responding.";
    return text.charAt(0).toUpperCase() + text.slice(1) + ".";
  }

  function overallChip(s) {
    if (s.central.connected === false) return chip("bad", "Central unreachable");
    if (!s.engine.connected) return chip("warn", "Engine not connected");
    if (s.last_health && !s.last_health.ok) return chip("bad", "Engine fault");
    if (s.central.connected === true) return chip("ok", "Online");
    return chip("info", "Connecting");
  }

  function renderPanel(s, reg) {
    const engineUp = s.engine.connected;
    const last = s.last_health;
    const healthy = engineUp && last && last.ok;
    const central = s.central.connected;

    const banners = [];
    if (reg.unintelligible) banners.push(banner("bad", reg.unintelligible, "The station key at WM_Central and at this station do not match, so Kafka messages cannot be decrypted. They are kept and processed once the keys match again (restore the key, or press \"Authenticate with Central\" to hand the agreed key to the Engine)."));
    if (reg.registry && reg.registry.reachable === false) banners.push(banner("warn", "WM_Registry is not responding.", "Registration, location changes and new tokens are unavailable; watering continues. Checking every 5 s."));
    if (central === false && ["token_expired", "no_token"].includes(reg.last_auth_failure)) banners.push(banner("bad", reg.last_auth_failure === "token_expired" ? "WM_Central denied: the token has expired" : "WM_Central denied: no token", "Press \"Get new token\" (WM_Registry issues a new short-lived token), then \"Authenticate with Central\"."));
    else if (central === false && reg.waiting_for && !reg.last_auth_failure) banners.push(banner("info", "Registered: waiting for authentication", reg.waiting_for));
    else if (central === false && reg.last_auth_failure === "keys_revoked") banners.push(banner("bad", "WM_Central restored (revoked) this station's keys", "The station is offline. Press \"Re-authenticate with Central\" to receive a new encryption key."));
    else if (central === false && ["bad_proof", "not_registered"].includes(reg.last_auth_failure)) banners.push(banner("bad", "WM_Central rejected this station's credential", "Reason: " + WM.reason(reg.last_auth_failure) + ". Unregister and register the station again."));
    else if (central === false) banners.push(banner("bad", "Unable to connect to WM_Central.", "Lost" + (s.central.down_since ? " at " + WM.time(s.central.down_since) : "") + "; retrying every second. A running irrigation continues until it ends; new waterings are refused until Central is back."));
    if (!engineUp) banners.push(banner("warn", "Engine not connected", "Waiting for WM_WS_E to connect on port " + s.engine_port + ". Central sees the station as faulted until an Engine is supervised."));
    else if (last && !last.ok) banners.push(banner("bad", "Engine reported a fault", (last.fault ? WM.reason(last.fault) + ": " : "") + (last.detail || "health check failed")));
    replace($("#banners"), banners);

    $("#head-ws").textContent = s.ws_id;
    $("#head-location").textContent = s.location || "—";
    replace($("#head-chips"), [overallChip(s),
      reg.key_version ? chip("info", "AES key v" + reg.key_version) : chip("plain", "no key yet")]);
    replace($("#overall"), []);

    WM.chain($("#chain"), [
      { icon: "E", name: "Engine (WM_WS_E)", state: !engineUp ? "not connected" : healthy ? "healthy" : "fault" },
      { icon: "M", name: "Monitor " + s.ws_id, state: s.location || "—", self: true,
        link: { ok: engineUp ? healthy : false, tag: "health checks" } },
      { icon: "C", name: "Central", state: central === true ? "authenticated" : central === false ? "unreachable" : "connecting",
        link: { ok: central, tag: "TLS socket " + s.central_address } },
    ]);

    replace($("#heartbeat"), s.health.map((h) => el("i", { class: h.ok ? "ok" : "bad", title: "#" + h.sequence + " " + (h.ok ? "OK" : "KO") + " at " + WM.time(h.time) })));
    replace($("#health-chip"), !engineUp ? WM.chip("DISCONNECTED", "No Engine") : healthy ? chip("ok", "OK") : chip("bad", "KO"));
    $("#health-sub").textContent = s.health.length ? "last " + s.health.length + " checks, every " + s.health_interval + " s" : "no checks yet";
    kv($("#health-kv"), [
      ["Engine session", engineUp ? "connected since " + WM.time(s.engine.since) : s.engine.since ? "lost at " + WM.time(s.engine.since) : "never connected"],
      ["Last check", last ? "#" + last.sequence + " · " + (last.ok ? "OK" : "KO") + " · " + WM.ago(last.time) : "—"],
      ["Timeout", s.health_timeout + " s"],
      ["Listening for Engine", "port " + s.engine_port, "mono"],
    ]);
    replace($("#fault"), s.fault_active ? el("div", { class: "fault", text: "Fault reported to Central" + (last && last.fault ? ": " + WM.reason(last.fault) : "") + ". It is cleared once the Engine answers OK again." }) : null);

    replace($("#central-chip"), central === true ? chip("ok", "Authenticated") : central === false ? chip("bad", "Unreachable") : WM.chip("PENDING", "Connecting"));
    kv($("#central-kv"), [
      ["Central address", s.central_address, "mono"],
      ["Authentication", reg.authenticated ? "challenge-response over TLS" : "not authenticated" + (reg.last_auth_failure ? " · " + WM.reason(reg.last_auth_failure) : "")],
      ["Encryption key", reg.key_version ? "AES-256-GCM v" + reg.key_version + " (memory only)" : "none"],
      ["Engine key", reg.engine_key_version ? "v" + reg.engine_key_version + (reg.engine_key_version === reg.key_version ? " · in sync" : " · updating") : "none"],
      ["Session", "#" + (s.central.session || 0) + (s.central.checked_at ? " · checked " + WM.ago(s.central.checked_at) : "")],
    ]);
    WM.outages($("#outages"), s.central.outages, central === false ? s.central.down_since : null);

    replace($("#registry-chip"), chip("ok", "Registered"));
    kv($("#registry-kv"), [
      ["Station ID", s.ws_id, "mono"],
      ["Location", s.location || "—"],
      ["Registered at", reg.registered_at ? new Date(reg.registered_at).toLocaleString() : "—"],
      ["WM_Registry", reg.registry_url || "not configured", "mono"],
      ["Auth token", tokenText(reg.token), "mono token-left"],
      ["Token renewal", reg.auto_renew_token ? "automatic reconnects ask WM_Registry for a new token" : "manual only (Get new token)"],
      ["WM_Registry status", reg.registry && reg.registry.reachable === false ? "not responding" : "responding"],
      ["Credential file", reg.credential_file || "—", "mono"],
    ]);
    lastToken = reg.token || null;
    if (!locationEdited) $("#location-input").value = s.location || "";
  }

  let lastToken = null;
  function tokenText(token) {
    if (!token || token.state === "NONE" || !token.expires_at) return "none (press Get new token)";
    const left = Math.max(0, (Date.parse(token.expires_at) - Date.now()) / 1000);
    if (left <= 0) return "EXPIRED at " + WM.time(token.expires_at) + " (TTL " + token.ttl_seconds + " s)";
    return "valid " + Math.ceil(left) + " s more (TTL " + token.ttl_seconds + " s, until " + WM.time(token.expires_at) + ")";
  }
  setInterval(() => {   
    document.querySelectorAll("#registry-kv .token-left, #login-kv .token-left").forEach((cell) => {
      if (lastToken) cell.textContent = tokenText(lastToken);
    });
  }, 1000);

  function render(s) {
    const reg = s.registration || {};
    lastReg = reg;
    const registered = Boolean(reg.registered);
    const loggedIn = registered && Boolean(reg.logged_in);
    $("#auth-view").hidden = loggedIn;
    $("#panel-view").hidden = !loggedIn;
    if (loggedIn) renderPanel(s, reg);
    else {
      replace($("#overall"), [registered ? chip("warn", "Not logged in") : chip("bad", "Not registered")]);
      renderAuth(s, reg);
    }
    if (lastRegistered === true && !registered) {
      registerPrefilled = false;
      $("#register-error").textContent = "";
    }
    lastRegistered = registered;
  }

  $("#location-input").addEventListener("input", () => { locationEdited = true; });
  $("#location-form").addEventListener("submit", async (event) => {
    event.preventDefault();
    const button = $("#location-submit");
    $("#location-error").textContent = "";
    button.disabled = true;
    try {
      const result = await WM.api("api/registry/location", { method: "POST", body: { location: $("#location-input").value.trim() } });
      if (result && result.ok === false) $("#location-error").textContent = describeError(result.error);
      else {
        locationEdited = false;
        WM.toast("Location updated", "ok", result.location);
      }
    } catch (error) {
      $("#location-error").textContent = describeError(error.message);
    } finally {
      button.disabled = false;
    }
  });

  async function action(button, path, okText) {
    button.disabled = true;
    try {
      const result = await WM.api(path, { method: "POST", body: {} });
      if (result && result.ok === false) WM.toast("Not done", "bad", describeError(result.error));
      else WM.toast(okText, "ok", result && result.message);
    } catch (error) {
      WM.toast("Request failed", "bad", describeError(error.message));
    } finally {
      button.disabled = false;
    }
  }
  $("#login-submit").addEventListener("click", async (e) => {
    const button = e.currentTarget;
    $("#login-error").textContent = "";
    button.disabled = true;
    button.textContent = "Logging in…";
    try {
      const result = await WM.api("api/central/authenticate", { method: "POST", body: {} });
      if (result && result.ok === false) $("#login-error").textContent = describeError(result.error);
      else WM.toast("Logged in", "ok", "Authenticated with WM_Central over TLS");
    } catch (error) {
      $("#login-error").textContent = describeError(error.message);
    } finally {
      button.disabled = !lastReg.registered;
      button.textContent = "Log in to WM_Central";
    }
  });
  $("#login-token").addEventListener("click", async (e) => {
    $("#login-error").textContent = "";
    await action(e.currentTarget, "api/registry/token", "New token from WM_Registry");
  });
  $("#central-logout").addEventListener("click", async (e) => {
    const button = e.currentTarget;
    const yes = await WM.confirm({ title: "Log out " + wsId + "?", message: "The session with WM_Central is closed and the station goes offline (new waterings are refused) until it logs in again. The registration and credential are kept.", confirmText: "Log out" });
    if (yes) action(button, "api/central/logout", "Logged out from WM_Central");
  });
  $("#central-authenticate").addEventListener("click", (e) => action(e.currentTarget, "api/central/authenticate", "Authenticated with WM_Central"));
  $("#registry-token").addEventListener("click", (e) => action(e.currentTarget, "api/registry/token", "New token from WM_Registry"));
  $("#registry-unregister").addEventListener("click", async (e) => {
    const button = e.currentTarget;
    const yes = await WM.confirm({ title: "Unregister " + wsId + "?", message: "The credential and encryption key are deleted, WM_Central drops the station at once (a running irrigation ends), and this page goes back to the registration form.", confirmText: "Unregister", danger: true });
    if (yes) action(button, "api/registry/unregister", "Station unregistered");
  });

  WM.stream({
    path: WM.config.streamPath || "stream",
    onState: render,
    onEvents: WM.eventTable({ body: $("#event-rows"), filter: $("#event-filter"), empty: $("#event-empty") }),
  });
})();
