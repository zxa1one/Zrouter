(() => {
  const root = document.documentElement;
  const key = "zrouter-appearance";
  const themes = ["light", "dark", "system"];
  const scheme = matchMedia("(prefers-color-scheme: dark)");
  const motion = matchMedia("(prefers-reduced-motion: reduce)");
  let channel;
  try { channel = new BroadcastChannel(key); } catch {}
  function normalize(value) {
    return {
      theme: themes.includes(value?.theme) ? value.theme : "light",
      reduced: value?.reduced === true,
    };
  }
  function read() {
    try { return normalize(JSON.parse(localStorage.getItem(key))); }
    catch { return normalize(); }
  }
  let preferences = read();
  const resolved = () => preferences.theme === "system" ? (scheme.matches ? "dark" : "light") : preferences.theme;
  const reduced = () => preferences.reduced || motion.matches;
  let nativePreference;
  function themeWindow() {
    if (location.pathname.endsWith("/menu-bar.html") || preferences.theme === nativePreference) return;
    try {
      const nativeWindow = window.__TAURI__?.window?.getCurrentWindow?.();
      if (!nativeWindow) return;
      nativePreference = preferences.theme;
      Promise.resolve(nativeWindow.setTheme(preferences.theme === "system" ? null : resolved())).catch(() => {});
    } catch {}
  }
  function persist() {
    try { localStorage.setItem(key, JSON.stringify(preferences)); } catch {}
  }
  function apply() {
    root.dataset.theme = resolved();
    root.dataset.motion = reduced() ? "reduced" : "full";
    window.dispatchEvent(new Event("zrouter-appearance"));
    themeWindow();
  }
  function save(update) {
    preferences = normalize({ ...preferences, ...update });
    persist();
    apply();
    try { channel?.postMessage(preferences); } catch {}
    try { Promise.resolve(window.__TAURI__?.event?.emit?.("zrouter-appearance-changed", preferences)).catch(() => {}); } catch {}
  }
  function receive(value) {
    const next = normalize(value);
    if (next.theme === preferences.theme && next.reduced === preferences.reduced) return;
    preferences = next;
    persist();
    apply();
  }
  channel?.addEventListener("message", (event) => receive(event.data));
  window.addEventListener("storage", (event) => { if (event.key === key) receive(read()); });
  for (const query of [scheme, motion]) {
    if (query.addEventListener) query.addEventListener("change", apply);
    else query.addListener?.(apply);
  }
  function syncVisibleTheme() {
    receive(read());
    if (root.dataset.theme !== resolved() || root.dataset.motion !== (reduced() ? "reduced" : "full")) apply();
  }
  window.addEventListener("focus", syncVisibleTheme);
  document.addEventListener("visibilitychange", () => { if (!document.hidden) syncVisibleTheme(); });
  window.zrouterAppearance = { preferences: () => ({ ...preferences }), resolved, reduced, save };
  apply();
  window.__TAURI__?.event?.listen?.("zrouter-appearance-changed", (event) => receive(event.payload)).catch(() => {});
})();
