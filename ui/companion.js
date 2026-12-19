function createCompanionStage(invoke, notice) {
  const byId = (id) => document.getElementById(id);
  const stage = byId("mascot");
  const image = byId("mascot-art");
  const video = byId("companion-video");
  const badge = byId("companion-badge");
  const mode = byId("companion-mode");
  const defaults = { light: "mascot.jpg", dark: "mascot-night.jpg" };
  const empty = { blend: true, muted: true, looping: true };
  const profiles = { light: empty, dark: empty };
  const pending = new Set();
  const loaded = new Set();
  const fileUrl = (path) => window.__TAURI__.core.convertFileSrc(path);
  const appearance = window.zrouterAppearance;
  let profile = appearance.resolved();
  let editing = profile;
  let media = empty;
  let state, legacyArt, videoReady = false, videoFailed = false;
  let artworkReady = false;
  let mainVisible = true, checkingVisibility = false;

  const lightMaskProbe = new Image();
  lightMaskProbe.onload = () => { stage.dataset.lightMask = "true"; };
  lightMaskProbe.src = "mascot-mask.png";

  function playback() {
    if (!media.video || videoFailed) return;
    if (!mainVisible || document.hidden) video.pause();
    else if (!video.ended) video.play().catch(refreshPlayback);
  }

  async function checkVisibility() {
    if (checkingVisibility || !media.video || document.hidden) return;
    checkingVisibility = true;
    try {
      const visible = await invoke("z_main_is_visible");
      if (typeof visible === "boolean" && visible !== mainVisible) {
        mainVisible = visible;
        playback();
      }
    } catch {} finally { checkingVisibility = false; }
  }

  function refreshSettings() {
    const summary = byId("companion-source");
    if (!summary) return;
    const prefs = profiles[editing];
    const waiting = pending.has(editing) || !loaded.has(editing);
    for (const button of document.querySelectorAll("[data-media-profile]")) {
      button.setAttribute("aria-pressed", String(button.dataset.mediaProfile === editing));
    }
    window.zrouterDynamics.moveIndicator(byId("media-profiles"));
    summary.textContent = waiting ? "正在读取或更新素材…" : editing === profile && videoFailed
      ? "视频无法播放，已切换至静态立绘。" : prefs.video ? "使用伴随视频"
      : prefs.image ? "使用自定义静态立绘" : "使用默认立绘";
    for (const key of ["blend", "muted", "looping"]) {
      const input = byId("companion-" + key);
      input.checked = prefs[key];
      input.disabled = waiting;
    }
    byId("companion-blend-label").textContent = editing === "dark" ? "柔光暗底融合" : "白底融合";
    byId("companion-reset").disabled = waiting || !prefs.imported;
    for (const button of document.querySelectorAll("[data-companion-kind]")) button.disabled = waiting;
  }

  function refreshPlayback() {
    const hasVideo = Boolean(media.video);
    video.hidden = !videoReady || videoFailed;
    image.hidden = !video.hidden || !artworkReady;
    stage.dataset.placeholder = String(video.hidden && !artworkReady);
    const playing = hasVideo && videoReady && !videoFailed && !video.paused && !video.ended;
    badge.dataset.playback = videoFailed ? "error" : playing ? "playing" : hasVideo ? "video" : "still";
    mode.textContent = videoFailed ? "视频不可用 · 已切换立绘" : !hasVideo ? "伴随立绘"
      : !videoReady ? "伴随视频 · 载入中" : playing ? (media.looping ? "伴随视频 · 循环中" : "伴随视频 · 播放中")
        : video.ended ? "伴随视频 · 已播完" : "伴随视频 · 已暂停";
    badge.querySelector("svg").hidden = !playing || !media.looping;
    stage.dataset.liveMedia = video.hidden ? "image" : "video";
    stage.dataset.artwork = media.image || (profile === "light" && legacyArt) ? "custom" : "default";
  }

  function refreshArtwork() {
    const source = media.image ? fileUrl(media.image) : (profile === "light" && legacyArt) || defaults[profile];
    if (image.getAttribute("src") !== source) {
      artworkReady = false;
      image.src = source;
      window.zrouterDynamics.animate(image, [{opacity: .3, transform: "scale(.987)"}, {opacity: 1, transform: "none"}], 320);
    }
  }

  function setRouteState(value) {
    if (state === value) return;
    state = value;
    legacyArt = null;
    refreshArtwork();
    invoke("z_mascot", { state: value }).then((art) => {
      if (state !== value || !art) return;
      legacyArt = art;
      refreshArtwork();
      refreshPlayback();
    }).catch(() => {});
  }

  function apply() {
    const next = profiles[profile];
    const changed = next.video !== media.video;
    media = next;
    stage.querySelector(".stage-media").dataset.blend = String(media.blend);
    refreshArtwork();
    video.muted = media.muted;
    video.loop = media.looping && !/\.webm$/i.test(media.video || "");
    if (changed) {
      video.pause();
      videoReady = false;
      videoFailed = false;
      if (media.video) {
        video.src = fileUrl(media.video);
        playback();
        checkVisibility();
      } else {
        video.removeAttribute("src");
        video.load();
      }
    }
    refreshPlayback();
    refreshSettings();
  }

  async function update(target, command, args = {}) {
    if (pending.has(target)) return;
    pending.add(target);
    refreshSettings();
    try {
      const next = await invoke(command, { ...args, profile: target });
      if (next) profiles[target] = { ...empty, ...next };
    } catch (error) {
      notice(error);
    } finally {
      pending.delete(target);
      loaded.add(target);
      if (target === profile) apply();
      else refreshSettings();
    }
  }

  function selectProfile(target) {
    if (!(target in profiles)) return;
    editing = target;
    if (!loaded.has(target)) update(target, "z_companion");
    refreshSettings();
  }

  window.addEventListener("zrouter-appearance", () => {
    const resolved = appearance.resolved();
    if (resolved !== profile) {
      profile = resolved;
      editing = resolved;
      apply();
      if (!loaded.has(resolved)) update(resolved, "z_companion");
    }
  });

  image.addEventListener("error", () => {
    if (image.getAttribute("src") !== defaults[profile]) image.src = defaults[profile];
    else {
      artworkReady = false;
      refreshPlayback();
    }
  });
  image.addEventListener("load", () => {
    artworkReady = true;
    refreshPlayback();
  });
  video.addEventListener("loadeddata", () => {
    if (!media.video) return;
    videoReady = true;
    refreshPlayback();
  });
  video.addEventListener("error", () => {
    if (!media.video) return;
    videoFailed = true;
    refreshPlayback();
    refreshSettings();
  });
  video.addEventListener("ended", () => {
    if (media.video && media.looping && !video.loop && !videoFailed) {
      // Reload WebM at EOF for WebKit versions that stop advancing after a seek.
      video.load();
      playback();
    }
    refreshPlayback();
  });
  for (const event of ["playing", "pause", "play", "emptied"]) video.addEventListener(event, refreshPlayback);

  apply();
  return {
    setRouteState, refreshSettings, selectProfile,
    load() {
      document.addEventListener("visibilitychange", () => { playback(); checkVisibility(); });
      window.addEventListener("focus", checkVisibility);
      window.__TAURI__.event.listen("zrouter-main-visible", ({payload}) => {
        mainVisible = payload;
        playback();
      }).catch(() => {});
      setInterval(checkVisibility, 800);
      for (const target of ["light", "dark"]) update(target, "z_companion");
    },
    importMedia: (kind) => update(editing, "z_import_companion", { kind }),
    setOption: (key, value) => {
      const { blend, muted, looping } = profiles[editing];
      update(editing, "z_companion_options", { blend, muted, looping, [key]: value });
    },
    reset: () => update(editing, "z_reset_companion"),
  };
}
