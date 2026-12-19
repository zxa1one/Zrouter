const assert = require("node:assert/strict");
const { spawn } = require("node:child_process");
const { once } = require("node:events");
const { mkdtemp, readFile, rm, writeFile } = require("node:fs/promises");
const http = require("node:http");
const { tmpdir } = require("node:os");
const path = require("node:path");
const { setTimeout: wait } = require("node:timers/promises");

const chrome = process.env.ZROUTER_TEST_CHROME || "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome";
const ui = path.resolve(__dirname, "../ui");
const types = { ".html": "text/html", ".js": "text/javascript", ".css": "text/css", ".png": "image/png", ".jpg": "image/jpeg" };
function fixture() {
  document.startViewTransition = () => { throw Error("WebKit transition failure fixture"); };
  const clients = [
    {id:"claude", attached:true, detected:true, paths:[], primaryId:"main"},
    {id:"codex", attached:false, detected:true, paths:[]},
    {id:"gemini", attached:false, detected:true, paths:[]},
    {id:"custom-demo", name:"自定义研测", protocol:"codex", attached:false, detected:true, paths:[]},
  ];
  const events = new Map();
  const calls = [];
  let request = 0;
  let paused = true;
  const lines = [{ id:"main", name:"Gemini Research Gateway Enterprise", format:"openai_chat", endpoint:"https://fixture.invalid/v1", model:"sample-model" }];
  const metrics = { latency:16000, firstTokenMs:4162, output:882 };
  const stats = [{ app:"claude", id:"main", name:lines[0].name, count:8, success:8, latency:145, switches:0, tokens:29, input:10, output:3, cacheRead:16, cacheCreation:0, reasoning:0, cost:1.23 }];
  const status = { running:true, address:"127.0.0.1", port:15722, active_targets:[{app_type:"claude", provider_id:"main"}] };
  const profiles = {
    light:{ blend:true, muted:true, looping:true },
    dark:{ blend:true, muted:true, looping:true },
  };
  async function invoke(name, args = {}) {
    calls.push([name,args]);
    switch (name) {
      case "z_desktop": return {
        version:"1.1.3", clients, preferences:{ selected:{ claude:true }, retries:3, circuitFailures:3, circuitCooldown:180, probeInterval:30, failoverStatuses:[503,429], tray:true },
        probes: request ? {} : {"claude/main":{outcome:"failed", status:403, requestUrl:lines[0].endpoint + "/chat/completions", error:"Fixture: stream required"}},
        traffic: request ? {latest:metrics, lines:{"claude/main":{metrics, lastSuccessAt:new Date().toISOString()}}} : {lines:{}},
      };
      case "z_retry_primary": window.test.tripped=false;return {outcome:"healthy",status:200};
      case "route_overview": return { circuits:window.test.tripped ? {main:{state:"open",remainingSeconds:126,failures:3}} : {}, status, config:{ listenAddress:"127.0.0.1", listenPort:15722 }, failover:true };
      case "route_lines": return args.app === "claude" ? (request?[...lines,{...lines[0],id:"second",name:"备用"}]:lines) : [];
      case "get_failover_queue": case "z_authenticity_baselines": return [];
      case "z_run_authenticity": return {
        conclusion:{verdict:"gateway", title:"底模特征吻合 · 疑似伪官/逆向网关", inferredLabel:"OpenAI 家族", tier:"档位相容", reason:"测试样本", candidates:[]},
        target:{app:"claude", line:lines[0].name, wire:"responses", declaredModel:"sample-model"},
        ignoredOutputCap:true,
        exchanges:[], token:{base:18644, baseCached:18432, hiddenPrefix:true, groups:[], recheck:{outcome:"recovered", first:{label:"中英文混合", inputTokens:1812, cachedTokens:48, delta:1800}, repeat:{inputTokens:21, cachedTokens:12, delta:9}}},
        protocol:Array.from({length:9}, (_, i)=>({label:"协议字段 "+i, mark:"present", detail:"原生协议结构与受控 SSE 返回一致。"})),
        ability:[], identity:[], signals:[], logs:[],
      };
      case "z_companion": return profiles[args.profile];
      case "z_import_companion": {
        const source = args.kind === "image" ? {image:"/icons/claude.png"} : {video:"/sample.mp4"};
        return profiles[args.profile] = { ...profiles[args.profile], ...source, imported:true };
      }
      case "z_companion_options": return profiles[args.profile] = { ...profiles[args.profile], ...args };
      case "z_main_is_visible": return true;
      case "z_packet": return {url:"https://mock.invalid",incoming:'{"prompt":"ping"}',outgoing:"{}",response:"ok"};
      case "z_replay": return {status:200,text:"test replay"};
      case "z_logs": return { stats, trend:[], savings:{cache:0.005,cacheCount:2}, quality:[{app:"claude",id:"main",hour:0,count:10,ok:6,limited:2,errors:2,ms:500}], rows:request ? [{
        eventId:String(request), event:"request", app:"claude", providerId:"main", name:lines[0].name,
        status:200, time:Math.floor(Date.now()/1000), latency:145, firstTokenMs:45, output:5, format:"openai_chat", cost:"0"
      }, {
        eventId:"balance", event:"request", app:"claude", providerId:"main", name:lines[0].name,
        status:403, insufficientBalance:true, model:"test-model", time:Math.floor(Date.now()/1000)-5,
        latency:120, format:"openai_chat", cost:"0"
      }] : [] };
      case "z_panel_data": return {running:true, port:15722, requests:8, cost:1.23, clients:[{
        app:"claude", attached:true, primary:"main", primaryName:lines[0].name, lines, latency:145,
      }]};
      default: return null;
    }
  }
  window.test = { events, calls, clients, addRequest:()=>{ request += 1; }, paused:()=>paused };
  Object.defineProperties(HTMLMediaElement.prototype, {
    paused: {get:()=>paused},
    src: {get(){return this.dataset.fixtureMedia || "";}, set(value){this.dataset.fixtureMedia=value;}},
  });
  HTMLMediaElement.prototype.play = async function () {
    paused = false;
    this.dispatchEvent(new Event("loadeddata"));
    this.dispatchEvent(new Event("playing"));
  };
  HTMLMediaElement.prototype.pause = function () { paused = true; this.dispatchEvent(new Event("pause")); };
  HTMLMediaElement.prototype.load = function () {};
  window.__TAURI__ = {
    core:{ invoke, convertFileSrc:(asset)=>asset, Channel:class {} },
    event:{ listen:async (name, callback) => {
      if (!events.has(name)) events.set(name, new Set());
      const listeners = events.get(name);
      listeners.add(callback);
      return () => listeners.delete(callback);
    } },
  };
}
async function cdp(url) {
  const socket = new WebSocket(url);
  await once(socket, "open");
  let id = 0;
  const pending = new Map();
  const errors = [];
  socket.addEventListener("message", (event) => {
    const data = JSON.parse(event.data);
    if (data.method === "Runtime.exceptionThrown") errors.push(data.params.exceptionDetails);
    if (!pending.has(data.id)) return;
    const [resolve, reject] = pending.get(data.id);
    pending.delete(data.id);
    if (data.error) reject(Error(data.error.message));
    else resolve(data.result);
  });
  const send = (method, params={}) => new Promise((resolve,reject) => {
    pending.set(++id,[resolve,reject]);
    socket.send(JSON.stringify({id,method,params}));
  });
  const evalJS = async (expression) => {
    const out = await send("Runtime.evaluate",{expression,awaitPromise:true,returnByValue:true});
    if (out.exceptionDetails) throw Error(out.exceptionDetails.exception?.description || out.exceptionDetails.text);
    return out.result.value;
  };
  await send("Runtime.enable");
  return { send, evalJS, errors, close:()=>socket.close() };
}
async function until(check) {
  for (let i=0;i<60;i++) {
    if (await check()) return;
    await wait(70);
  }
  throw Error("Smoke test condition timed out");
}
const server = http.createServer(async (req,res) => {
  const file = path.join(ui, new URL(req.url, "http://localhost").pathname);
  try {
    const data = await readFile(file);
    res.writeHead(200, { "Content-Type":types[path.extname(file)] || "application/octet-stream" });
    res.end(data);
  } catch { res.writeHead(404).end(); }
});
(async () => {
  const profile = await mkdtemp(path.join(tmpdir(),"zrouter-appearance-chrome-"));
  await new Promise(resolve=>server.listen(0,"127.0.0.1",resolve));
  const origin = `http://127.0.0.1:${server.address().port}`;
  const browserProcess = spawn(chrome, ["--headless=new","--no-first-run","--disable-background-networking","--disable-renderer-backgrounding","--disable-background-timer-throttling","--remote-debugging-port=0",`--user-data-dir=${profile}`,"about:blank"], {stdio:"ignore"});
  const sessions = [];
  let port;
  try {
    await until(async () => {
      try { port = (await readFile(path.join(profile,"DevToolsActivePort"),"utf8")).split("\n")[0]; return true; }
      catch { return false; }
    });
    async function open(page,width,height) {
      const target = await fetch(`http://127.0.0.1:${port}/json/new?about:blank`,{method:"PUT"}).then(r=>r.json());
      const browser = await cdp(target.webSocketDebuggerUrl);
      sessions.push(browser);
      await browser.send("Page.enable");
      await browser.send("Emulation.setDeviceMetricsOverride",{width,height,deviceScaleFactor:1,mobile:false});
      await browser.send("Page.addScriptToEvaluateOnNewDocument",{source:`(${fixture.toString()})();`});
      await browser.send("Page.navigate",{url:origin+"/"+page});
      await until(()=>browser.evalJS('document.readyState === "complete" && Boolean(window.zrouterAppearance)'));
      return browser;
    }
    const main = await open("index.html",1280,840);
    const menu = await open("menu-bar.html",365,365);
    async function coordinates(selector) {
      const { hit, ...position } = await main.evalJS(`(() => {
        const button = document.querySelector(${JSON.stringify(selector)});
        const r = button.getBoundingClientRect();
        const x = r.x+r.width/2, y = r.y+r.height/2;
        return {x,y,hit:button.contains(document.elementFromPoint(x,y))};
      })()`);
      assert(hit, selector + " must receive the click");
      return position;
    }
    async function click(selector) {
      const position = await coordinates(selector);
      await main.send("Input.dispatchMouseEvent", {type:"mousePressed", ...position, button:"left", clickCount:1});
      await main.send("Input.dispatchMouseEvent", {type:"mouseReleased", ...position, button:"left", clickCount:1});
    }
    const select = async (name) => {
      const before = await main.evalJS('document.documentElement.dataset.theme');
      await click(`[data-theme-choice=${name}]`);
      assert.deepEqual(await main.evalJS('(() => { const button = document.querySelector("#theme-control [aria-pressed=true]"); return [button.dataset.themeChoice, getComputedStyle(button).transitionProperty, button.getAnimations().length]; })()'),[name,"none",0]);
      if (name !== "system") {
        assert.equal(await main.evalJS('document.documentElement.dataset.theme'), name);
        const reduced = await main.evalJS('zrouterAppearance.reduced()');
        if (before !== name) {
          assert.equal(await main.evalJS('document.body.getAnimations().some(a => a.transitionProperty === "background-color")'), !reduced);
        }
        const expected = name === "dark" ? "rgb(8, 13, 26)" : "rgba(0, 0, 0, 0)";
        await until(async () => await main.evalJS('getComputedStyle(document.querySelector("main")).backgroundColor') === expected);
      }
      await until(()=>main.evalJS(`zrouterAppearance.preferences().theme === "${name}" && document.documentElement.dataset.theme === zrouterAppearance.resolved()`));
      assert.equal(await main.evalJS('JSON.parse(localStorage.getItem("zrouter-appearance"))?.theme || "light"'), name);
    };
    const views = ["dashboard","clients","routes","authenticity","settings"];
    async function navigate(view) {
      await main.evalJS(`document.querySelector('[data-view=${view}]').click()`);
      await until(()=>main.evalJS(`document.querySelector("#view").dataset.view === "${view}" && Boolean(document.querySelector("#view .card"))`));
    }
    async function scopeGeometry(selector) {
      return main.evalJS(`(() => {
        const button = document.querySelector(${JSON.stringify(selector)});
        const {fontSize, padding, gap, transform} = getComputedStyle(button);
        const {x,y,width,height} = button.getBoundingClientRect();
        return {fontSize, padding, gap, transform, x,y,width,height};
      })()`);
    }
    async function checkClientMotion() {
      for (const id of ["claude","codex","gemini"]) {
        const selector = `[data-scope-id=${id}]`;
        await main.send("Input.dispatchMouseEvent", {type:"mouseMoved",x:5,y:5});
        const before = await scopeGeometry(selector);
        assert.equal(before.fontSize, "14px");
        await main.send("Input.dispatchMouseEvent", {type:"mouseMoved", ...await coordinates(selector)});
        assert(await main.evalJS(`document.querySelector(${JSON.stringify(selector)}).matches(':hover')`));
        assert.deepEqual(await scopeGeometry(selector), before);
        await click(selector);
        assert.deepEqual(await scopeGeometry(selector), before);
        const active = await main.evalJS(`(() => {
          const group = document.querySelector('#scope-wrap');
          const button = group.querySelector('[aria-pressed=true]');
          const fill = getComputedStyle(button, '::before');
          return [button.dataset.scopeId, fill.backgroundImage.startsWith('linear-gradient'), fill.transitionDuration, Boolean(group.querySelector('.segment-indicator'))];
        })()`);
        assert.deepEqual(active, [id,true,"0.18s",false]);
        await until(() => main.evalJS(`getComputedStyle(document.querySelector(${JSON.stringify(selector)}), '::before').opacity === '1'`));
      }
      await click('[data-scope-id=claude]');
      await until(() => main.evalJS('getComputedStyle(document.querySelector("[data-scope-id=claude]"), "::before").opacity === "1"'));
      await main.send("Input.dispatchMouseEvent", {type:"mouseMoved",x:5,y:5});
      assert(await main.evalJS('document.querySelector("#scope-wrap").getBoundingClientRect().bottom < document.querySelector("#view .card").getBoundingClientRect().top'));
    }
    async function screen(browser, name) {
      if (!process.env.ZROUTER_SMOKE_SCREENSHOTS) return;
      const shot = await browser.send("Page.captureScreenshot",{format:"png"});
      await writeFile(path.join(process.env.ZROUTER_SMOKE_SCREENSHOTS,name+".png"),Buffer.from(shot.data,"base64"));
    }
    await menu.evalJS('test.events.get("zrouter-panel-visible").forEach(callback => callback({payload:true}))');
    await until(()=>menu.evalJS('document.querySelector("#requests").textContent === "8"'));
    await main.send("Page.bringToFront");
    async function checkDragTargets() {
      const targets = await main.evalJS(`(() => {
        const center = selector => {
          const rect = document.querySelector(selector).getBoundingClientRect();
          return [rect.x + rect.width/2, rect.y + rect.height/2];
        };
        const points = [[innerWidth / 2, 9], center(".brand strong"), [6, 300],
          [innerWidth - 11, 300], center("#engine-speed"), [innerWidth / 2, innerHeight - 6],
          center("[data-theme-choice=dark]"), center("#enable"), center("[data-scope-id=codex]"),
          center("nav button"), center(".client-tile")];
        return points.map(([x,y]) => document.elementFromPoint(x,y).dataset.tauriDragRegion === "");
      })()`);
      assert.deepEqual(targets, [true,true,true,true,true,true,false,false,false,false,false]);
    }
    await checkDragTargets();
    const currentClient = () => main.evalJS('document.querySelector("#scope-items [aria-pressed=true]")?.dataset.scopeId');
    async function reloadClient(expected) {
      await main.evalJS("window.beforeReload = true");
      await main.send("Page.reload");
      await until(() => main.evalJS('!window.beforeReload && Boolean(document.querySelector(".client-panel"))'));
      assert.equal(await currentClient(), expected);
    }
    await click('[data-scope-id=codex]');
    await navigate("routes");
    assert.equal(await currentClient(), "codex");
    await navigate("dashboard");
    assert.equal(await currentClient(), "codex");
    assert(await main.evalJS('!test.calls.some(([name]) => name === "z_select")'));
    await reloadClient("codex");
    assert(await main.evalJS('document.querySelector("[data-scope-id=codex] .scope-ring").getAnimations().length > 0'));
    assert(await main.evalJS('document.querySelector("[data-select=claude]").checked && !document.querySelector("[data-select=codex]").checked'));
    await main.evalJS('document.querySelector("[data-scope-id=custom-demo]").click()');
    await reloadClient("custom-demo");
    await main.evalJS('test.clients.pop(); refresh()');
    assert.equal(await currentClient(), "claude");
    await reloadClient("custom-demo");
    await click('[data-scope-id=claude]');
    assert.equal(await main.evalJS('document.querySelectorAll("#theme-control button[data-tauri-drag-region=false]").length'),3);
    await select("dark");
    for (const theme of ["light","dark"]) {
      await select(theme);
      await until(()=>menu.evalJS(`document.documentElement.dataset.theme === "${theme}"`));
      for (const view of views) {
        await navigate(view);
        await wait(360);
        if (view === "dashboard" || view === "routes") await checkClientMotion();
        const styles = await main.evalJS(`[getComputedStyle(document.querySelector("main")).backgroundColor,
          getComputedStyle(document.querySelector("#view .card")).backgroundColor,
          getComputedStyle(document.querySelector("#view .card")).backgroundImage]`);
        assert.equal(styles[0],theme === "dark" ? "rgb(8, 13, 26)" : "rgba(0, 0, 0, 0)",theme+"/"+view);
        if (theme === "dark") assert(!styles.some(s=>/rgb\(25[0-5], 25[0-5], 2[3-5][0-9]\)/.test(s)),view+":"+styles);
        if (theme === "dark") {
          if (view === "authenticity") {
            assert.equal(await main.evalJS('document.querySelector("[name=line]").value'),"");
            await main.evalJS('(()=>{const s=document.querySelector("[name=line]");s.selectedIndex=1;s.dispatchEvent(new Event("change",{bubbles:true}));const r=document.querySelector("[name=rounds]");r.value="3";r.dispatchEvent(new Event("change",{bubbles:true}))})()');
            await main.evalJS('document.querySelector(".auth-advanced").open = true');
            assert.equal(await main.evalJS('document.querySelector("[name=cooldownMs]").valueAsNumber'),1200);
            await main.evalJS('document.querySelector("[name=cooldownMs]").value = 1500');
            await main.evalJS('document.querySelector(".auth-task button[type=submit]").click()');
            await until(()=>main.evalJS('Boolean(document.querySelector(".auth-models"))'));
            assert.equal(await main.evalJS('new Set(test.calls.filter(([n])=>n==="z_run_authenticity").map(c=>c[1].options.runId)).size'),3);
            assert.equal(await main.evalJS('document.querySelectorAll(".history-list>div").length'),3);
            assert.equal(await main.evalJS('window.test.calls.find(([name]) => name === "z_run_authenticity")[1].options.cooldownMs'),1500);
            assert.equal(await main.evalJS('document.querySelector(".auth-verdict").dataset.mood'),"warn");
            assert(await main.evalJS('document.querySelector(".auth-verdict").textContent.includes("上游忽略输出上限参数")'));
            assert(await main.evalJS('document.querySelector(".auth-history").textContent.includes("本批融合")'));
            assert(await main.evalJS('document.querySelector(".auth-evidence-card .auth-gateway-notice").textContent.includes("18432 tokens · 98.9%")'));
            const review = await main.evalJS(`(() => {
              const bar = document.querySelector('.auth-models');
              const note = [...document.querySelectorAll('.auth-evidence-card p')].find(el => el.textContent.includes('未验证签发方'));
              return {background:getComputedStyle(bar).backgroundColor,
                clear: note.getBoundingClientRect().bottom < note.parentElement.getBoundingClientRect().bottom,
                recheck: document.querySelector('.auth-recheck').textContent.includes('cached_tokens 48')};
            })()`);
            assert.deepEqual(review,{background:"rgb(14, 23, 44)",clear:true,recheck:true});
          }
          const pale = await main.evalJS(`[...document.querySelectorAll("#view :is(button, input:not([type=checkbox]), select, .card, .failover-strip, .safety-readout)")].filter(el=>el.getClientRects().length)
            .filter(el=>{const [r,g,b,a=1]=getComputedStyle(el).backgroundColor.match(/[\\d.]+/g).map(Number); return r>188 && g>188 && b>188 && a>.4;})
            .map(el=>el.className || el.getAttribute("name") || el.tagName)`);
          assert.deepEqual(pale,[],view);
        }
        await screen(main, theme+"-"+view);
      }
      await screen(menu, theme+"-menu");
      await navigate("routes");
      await main.evalJS('document.querySelector("[data-action=new-line]").click()');
      assert(await main.evalJS('document.querySelector("dialog").open'));
      await wait(360);
      if (theme === "dark") {
        assert.equal(await main.evalJS('getComputedStyle(document.querySelector(".dialog-actions")).backgroundColor'),"rgb(17, 27, 51)");
        assert.equal(await main.evalJS('getComputedStyle(document.querySelector("fieldset legend")).color'),"rgb(161, 183, 255)");
      }
      await screen(main,theme+"-dialog");
      await main.evalJS('document.querySelector("#close-dialog").click()');
      await until(()=>main.evalJS('!document.querySelector("dialog").open'));
    }
    await main.send("Page.reload");
    await until(()=>main.evalJS('document.documentElement.dataset.theme === "dark" && Boolean(document.querySelector("[data-scope-id=custom-demo]"))'));
    assert.equal(await main.evalJS('document.querySelector("#mascot-art").getAttribute("src")'),"mascot-night.jpg");
    assert.equal(await main.evalJS('document.querySelector(".stage-controls")'),null);
    assert.equal(await main.evalJS('document.querySelector(".bubble, #mascot-speech")'),null);
    assert.equal(await main.evalJS('getComputedStyle(document.querySelector(".stage-badge")).opacity'),"0");
    assert(await main.evalJS('getComputedStyle(document.querySelector("#mascot-art")).maskImage.includes("mascot-night-mask.png")'));
    await main.evalJS('window.scopeClaude = document.querySelector("[data-scope-id=claude]");');
    await navigate("routes");
    assert(await main.evalJS('window.scopeClaude === document.querySelector("[data-scope-id=claude]")'));
    await main.evalJS('document.querySelector("[data-scope-id=custom-demo]").click()');
    assert(await main.evalJS('document.querySelector("[data-scope-id=custom-demo]").getAttribute("aria-pressed") === "true" && document.querySelector("#view").textContent.includes("Codex CLI")'));
    assert.equal(await main.evalJS('document.querySelector("nav [data-view=logs]")'), null);
    assert(await main.evalJS('document.querySelector(".brand-avatar")?.getAttribute("src") === "icons/zrouter-avatar.png"'));
    await navigate("dashboard");
    assert(await main.evalJS('document.querySelector(".client-panel .takeover-label")?.textContent.includes("接管范围") && document.querySelectorAll(".client-grid .client-tile").length === 4 && document.querySelector(".client-grid [data-select=claude]").checked && Boolean(document.querySelector(".client-grid .client-tile.active .tile-live-dot"))'));
    assert(await main.evalJS('document.querySelector(".scope-bar button:not([hidden])").offsetHeight === 44 && document.querySelector(".scope-bar .client-mark img").offsetWidth === 20 && document.querySelector(".scope-status").textContent.includes("已接管")'));
    await click('[data-scope-id=claude]');
    await main.evalJS("test.tripped=true; refresh()");
    await until(()=>main.evalJS('document.querySelector(".breaker-strip")?.textContent.includes("126s")'));
    assert(await main.evalJS('document.querySelector(".breaker-strip").textContent.includes("连续失败 3 次")'));
    await navigate("routes");
    assert(await main.evalJS('!!document.querySelector("[data-action=retry-primary]")'));
    await navigate("dashboard");
    await main.evalJS('document.querySelector("[data-action=retry-primary]").click()');
    await until(()=>main.evalJS('!document.querySelector(".breaker-strip") && test.calls.some(([n,a])=>n==="z_retry_primary" && a.app==="claude" && a.id==="main")'));
    assert(await main.evalJS('document.querySelector(".probe-error").title.includes("HTTP 403") && document.querySelector(".probe-error").title.includes("stream required")'));
    await navigate("routes");
    await main.evalJS('test.addRequest(); refresh()');
    await until(()=>main.evalJS('!document.querySelector(".probe-error") && document.querySelector(".probe-latency").title.includes("最近可用") && document.querySelector("#engine-speed").textContent === "74.5 tok/s" && document.querySelector("#engine-ttft").textContent === "4162 ms"'));
    await navigate("dashboard");
    await until(()=>main.evalJS('document.querySelector(".live-rows").textContent.includes("HTTP 200 OK")'));
    await main.evalJS('test.addRequest(); refresh()');
    await until(()=>main.evalJS('document.querySelector("#global-status.traffic-pulse") !== null'));
    await until(()=>main.evalJS('document.querySelector("[data-generation]").textContent === "74.5 tok/s" && document.querySelector("[data-ttft]").textContent === "4162 ms" && document.querySelector("[data-latency]").textContent === "16000 ms"'));
    assert(await main.evalJS('document.querySelector(".live-rows [data-id=balance]").textContent.includes("HTTP 403 · 线路余额不足")'));
    await main.evalJS('document.querySelector(".live-rows [data-id=balance]").click()');
    await until(()=>main.evalJS('!!document.querySelector("#packet-target")'));
    assert(await main.evalJS('document.querySelector("dialog").textContent.includes("test-model · HTTP 403 · 线路余额不足") && document.querySelector("dialog").textContent.includes("API Key 可用额度")'));
    assert(await main.evalJS('!document.querySelector("#packet-target").value && document.querySelector("#packet-send").disabled'));
    await main.evalJS('(()=>{let t=document.querySelector("#packet-target");t.value="second";t.onchange()})()');
    assert(await main.evalJS('!document.querySelector("#packet-model").value && document.querySelector("#packet-send").disabled'));
    await main.evalJS('(()=>{let m=document.querySelector("#packet-model");m.value="my-model";m.oninput();document.querySelector("#packet-send").click()})()');
    await until(()=>main.evalJS('document.querySelector("#packet-result").textContent.includes("test replay")'));
    assert(await main.evalJS('test.calls.some(([n,a])=>n==="z_replay" && a.target==="second" && a.model==="my-model")'));
    await main.evalJS('document.querySelector("#submit-dialog").click()');
    await wait(300);
    await main.evalJS('document.querySelector("[data-action=log-filter-toggle]").click()');
    await until(()=>main.evalJS('Boolean(document.querySelector("[data-log-status]"))'));
    await main.evalJS('document.querySelector("[data-action=log-errors-only]").click()');
    await until(()=>main.evalJS('document.querySelector("[data-action=log-errors-only]").textContent.includes("✓")'));
    await main.evalJS('document.querySelector("[data-action=log-errors-only]").click(); document.querySelector("[data-action=log-filter-toggle]").click()');
    await wait(120);
    assert(await main.evalJS('document.querySelector(".line-tag").title.includes("Enterprise")'));
    await main.send("Emulation.setDeviceMetricsOverride",{width:880,height:650,deviceScaleFactor:1,mobile:false});
    await wait(350);
    await checkDragTargets();
    await main.evalJS('notice("测试通知")');
    assert(await main.evalJS('document.querySelector("#notice").getBoundingClientRect().top > document.querySelector("#scope-wrap").getBoundingClientRect().bottom'));
    await main.evalJS('notice("")');
    assert(await main.evalJS('document.documentElement.scrollWidth <= 880 && document.querySelector(".line-tag").clientWidth > 100'));
    assert(await main.evalJS('document.querySelector("#scope-wrap").getBoundingClientRect().bottom < document.querySelector("#view .card").getBoundingClientRect().top'));
    await screen(main,"dark-compact");
    await navigate("settings");
    assert(await main.evalJS('document.querySelector("[name=singleLineBreaker]").checked'));
    assert(await main.evalJS('Boolean(document.querySelector("[data-action=check-update]"))'));
    await main.evalJS('document.querySelector("[name=singleLineBreaker]").click();document.querySelector("#settings-form").requestSubmit()');
    await until(()=>main.evalJS('test.calls.some(([n,a])=>n==="z_settings" && a.values.singleLineBreaker===false)'));
    await main.evalJS('document.querySelector("#appearance-reduced").click()');
    await until(()=>menu.evalJS('document.documentElement.dataset.motion === "reduced"'));
    await main.evalJS('document.querySelector("[data-media-profile=dark]").click(); document.querySelector("[data-companion-kind=image]").click()');
    await until(()=>main.evalJS('test.calls.some(([name,args])=>name==="z_import_companion" && args.profile==="dark")'));
    await select("light");
    await main.evalJS('document.querySelector("[data-companion-kind=video]").click()');
    await until(()=>main.evalJS('!test.paused() && !document.hidden'));
    await main.evalJS('test.events.get("zrouter-main-visible").forEach(callback => callback({payload:false}))');
    assert(await main.evalJS('test.paused()'));
    await main.evalJS('test.events.get("zrouter-main-visible").forEach(callback => callback({payload:true}))');
    assert(await main.evalJS('!test.paused()'));
    await main.evalJS('document.querySelector("#companion-looping").click()');
    await until(()=>main.evalJS('test.calls.some(([name,args])=>name==="z_companion_options" && args.profile==="light" && !args.looping)'));
    assert(await main.evalJS('!document.querySelector("#companion-video").loop'));
    await select("system");
    assert.equal(await main.evalJS('document.querySelector("#appearance-theme").value'),"system");
    await menu.send("Emulation.setEmulatedMedia",{features:[{name:"prefers-color-scheme",value:"dark"}]});
    await main.send("Emulation.setEmulatedMedia",{features:[{name:"prefers-color-scheme",value:"dark"}]});
    await until(()=>main.evalJS('document.documentElement.dataset.theme === "dark"'));
    await menu.send("Page.bringToFront");
    await until(()=>menu.evalJS('document.documentElement.dataset.theme === "dark"'));
    await main.send("Page.bringToFront");
    await until(()=>main.evalJS('document.querySelector("#mascot-art").getAttribute("src") === "/icons/claude.png" && !document.querySelector("#mascot-art").hidden'));
    await menu.send("Emulation.setEmulatedMedia",{features:[{name:"prefers-color-scheme",value:"light"}]});
    await main.send("Emulation.setEmulatedMedia",{features:[{name:"prefers-color-scheme",value:"light"}]});
    await until(()=>main.evalJS('document.documentElement.dataset.theme === "light"'));
    await menu.send("Page.bringToFront");
    await until(()=>menu.evalJS('document.documentElement.dataset.theme === "light"'));
    await main.send("Page.bringToFront");
    await main.evalJS('const option = document.querySelector("#appearance-theme"); option.value = "dark"; option.dispatchEvent(new Event("change", {bubbles:true}));');
    assert.equal(await main.evalJS('document.querySelector("#theme-control [aria-pressed=true]").getAttribute("aria-label")'),"深蓝暗夜");
    assert.deepEqual(main.errors,[]);
    assert.deepEqual(menu.errors,[]);
    console.log("Appearance smoke passed: avatar icon, client selection persistence and fallback, drag regions, routing pages, five pages in both themes, reduced motion, menu sync, health, metrics and companion visibility.");
  } finally {
    sessions.forEach(session=>session.close());
    const done = once(browserProcess,"exit");
    browserProcess.kill();
    await done;
    server.close();
    await rm(profile,{recursive:true,force:true,maxRetries:5,retryDelay:100});
  }
})().catch(error=>{ console.error(error); server.close(); process.exitCode=1; });
