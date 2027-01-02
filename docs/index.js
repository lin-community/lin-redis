(() => {
  "use strict";
  const root = document.documentElement;
  const isZh = root.dataset.defaultLang === "zh" || root.lang.toLowerCase().startsWith("zh");
  const $ = (id) => document.getElementById(id);
  const toastEl = $("toast");
  let toastTimer = null;

  function showToast(msg) {
    if (!toastEl) return;
    toastEl.textContent = msg;
    toastEl.classList.add("show");
    clearTimeout(toastTimer);
    toastTimer = setTimeout(() => toastEl.classList.remove("show"), 1800);
  }

  async function copyText(text, btn) {
    try {
      await navigator.clipboard.writeText(text);
    } catch {
      const ta = document.createElement("textarea");
      ta.value = text;
      ta.style.cssText = "position:fixed;opacity:0";
      document.body.appendChild(ta);
      ta.select();
      document.execCommand("copy");
      ta.remove();
    }
    if (btn) {
      btn.classList.add("copied");
      setTimeout(() => btn.classList.remove("copied"), 1500);
    }
    showToast(isZh ? "已复制到剪贴板" : "Copied to clipboard");
  }

  const themeBtn = $("themeBtn");
  if (themeBtn) {
    themeBtn.addEventListener("click", () => {
      const next = root.dataset.theme === "dark" ? "light" : "dark";
      root.dataset.theme = next;
      try { localStorage.setItem("lin-doc-theme", next); } catch {}
    });
  }

  const langBtn = $("langBtn");
  if (langBtn) {
    langBtn.addEventListener("click", () => {
      location.href = langBtn.dataset.href || (isZh ? "../" : "zh/");
    });
  }

  const menuBtn = $("menuBtn");
  const mainNav = $("mainNav");
  if (menuBtn && mainNav) {
    menuBtn.addEventListener("click", () => {
      const open = mainNav.classList.toggle("open");
      menuBtn.setAttribute("aria-expanded", String(open));
    });
    mainNav.querySelectorAll("a").forEach((a) => {
      a.addEventListener("click", () => {
        mainNav.classList.remove("open");
        menuBtn.setAttribute("aria-expanded", "false");
      });
    });
  }

  document.querySelectorAll("[data-copy]").forEach((b) => {
    b.addEventListener("click", () => copyText(b.dataset.copy || "", b));
  });
  document.querySelectorAll(".copy-code-btn").forEach((b) => {
    b.addEventListener("click", () => {
      const pre = b.closest(".code-window")?.querySelector("pre");
      if (pre) copyText(pre.textContent.trim(), b);
    });
  });

  // Hero code tabs
  const heroTabs = $("heroTabs");
  const heroCode = $("heroCode");
  const heroFootTag = $("heroFootTag");
  const heroCopyBtn = $("heroCopyBtn");
  const HERO = {
    embed: {
      tag: isZh ? "src/main.lin · 嵌入式零 FFI 缓存引擎" : "src/main.lin · Embeddable Zero-FFI Engine",
      code: [
        "import lin_redis",
        "",
        "pub fun Main() -> I64 {",
        "\tlet store = lin_redis.RedisStore.New(lin_redis.StoreConfig{ maxKeys: 10000; maxMemoryBytes: 0 })",
        "\tlet now = lin_redis.NowMillis()",
        "\t_ = store.Execute([\"SET\", \"greeting\", \"hello-lin\", \"EX\", \"60\"], now)",
        "\t_ = store.Execute([\"ZADD\", \"scores\", \"100\", \"alice\", \"250\", \"bob\"], now)",
        "\tlet reply = store.Execute([\"GET\", \"greeting\"], now)",
        "\tmatch reply.0 {",
        "\t\t.Bulk(v) => Println(v)",
        "\t\t_ => {}",
        "\t}",
        "\t0",
        "}"
      ].join("\n")
    },
    server: {
      tag: isZh ? "单二进制服务端 · TLS 1.3/mTLS + AOF + AUTH" : "Single Binary · TLS 1.3/mTLS + AOF + AUTH",
      code: [
        "# Build standalone pure-Lin binary (Lin >= 0.22.0)",
        "lin build cmd/lin-redis --opt speed --strip -o lin-redis",
        "",
        "./lin-redis \\",
        "  --listen 127.0.0.1:6379 \\",
        "  --tls-listen 127.0.0.1:6380 \\",
        "  --tls-cert server.crt --tls-key server.key \\",
        "  --tls-ca client-ca.crt --tls-require-client-cert \\",
        "  --data ./redis-data --aof \\",
        "  --requirepass 'change-me-strong-secret' --maxkeys 100000"
      ].join("\n")
    },
    streams: {
      tag: isZh ? "Streams + 阻塞队列 · Channel.RecvTimeoutMs 唤醒" : "Streams & Blocking Queues · Channel.RecvTimeoutMs",
      code: [
        "# Monotonic <ms>-<seq> stream with MAXLEN",
        "XADD events MAXLEN 10000 * svc gateway status 200 latency_us 42",
        "XREAD COUNT 16 BLOCK 5000 STREAMS events 0-0",
        "",
        "# Multi-key FIFO blocking list queue",
        "BLPOP jobs:critical jobs:default 5",
        "",
        "# Optimistic CAS transaction",
        "WATCH balance:alice",
        "MULTI",
        "SET balance:alice 950",
        "EXEC"
      ].join("\n")
    },
    replica: {
      tag: isZh ? "主从 PSYNC 复制 · 1 MiB 积压缓冲与故障切换" : "Master-Replica PSYNC · 1 MiB Backlog & Failover",
      code: [
        "./lin-redis \\",
        "  --listen 127.0.0.1:6381 \\",
        "  --replicaof 127.0.0.1 6379 \\",
        "  --masterauth 'change-me-strong-secret'",
        "",
        "# Inspect replication offset & promote on failover",
        "ROLE",
        "INFO replication",
        "REPLICAOF NO ONE"
      ].join("\n")
    }
  };

  let curTab = "embed";
  function renderHero(k) {
    const it = HERO[k] || HERO.embed;
    curTab = k;
    const c = heroCode?.querySelector("code");
    if (c) c.textContent = it.code;
    if (heroFootTag) heroFootTag.textContent = it.tag;
    heroTabs?.querySelectorAll("[data-hero-tab]").forEach((t) => {
      const on = t.dataset.heroTab === k;
      t.classList.toggle("active", on);
      t.setAttribute("aria-selected", String(on));
    });
  }
  if (heroTabs) {
    heroTabs.querySelectorAll("[data-hero-tab]").forEach((b) => {
      b.addEventListener("click", () => renderHero(b.dataset.heroTab));
    });
    renderHero("embed");
  }
  heroCopyBtn?.addEventListener("click", () => copyText((HERO[curTab] || HERO.embed).code, heroCopyBtn));

  // Interactive Deployment & Persistence Configurator + RESP2/RESP3 Wire Inspector
  const presetWrap = $("presetButtons");
  const cliOut = $("cliOutput");
  const respOut = $("respOutput");
  if (!presetWrap || !cliOut || !respOut) return;

  const pillsOut = $("summaryPills");
  const countOut = $("summaryCount");
  const noteOut = $("summaryNote");
  const PRESETS = {
    cache:   { role: "primary", persist: "memory",  tls: "tcp",   auth: "off", maxkeys: "100000", maxmem: "64MiB",  memlimit: "512MiB", maxconns: "512",  proto: "resp2" },
    durable: { role: "primary", persist: "aof-rdb", tls: "tcp",   auth: "on",  maxkeys: "100000", maxmem: "256MiB", memlimit: "512MiB", maxconns: "1024", proto: "resp3" },
    mtls:    { role: "primary", persist: "aof-rdb", tls: "mtls",  auth: "on",  maxkeys: "250000", maxmem: "256MiB", memlimit: "1GiB",   maxconns: "1024", proto: "resp3" },
    replica: { role: "replica", persist: "rdb",     tls: "tls13", auth: "on",  maxkeys: "100000", maxmem: "256MiB", memlimit: "512MiB", maxconns: "512",  proto: "resp2" }
  };

  let st = { ...PRESETS.durable };
  let curPreset = "durable";

  const respArr = (parts) =>
    "*" + parts.length + "\\r\\n" + parts.map((p) => "$" + p.length + "\\r\\n" + p + "\\r\\n").join("");

  function buildCli(s) {
    const out = ["./lin-redis \\", "  --listen " + (s.role === "replica" ? "127.0.0.1:6381" : "127.0.0.1:6379") + " \\"];
    if (s.tls !== "tcp") {
      out.push("  --tls-listen " + (s.role === "replica" ? "127.0.0.1:6382" : "127.0.0.1:6380") + " \\");
      out.push("  --tls-cert server.crt --tls-key server.key \\");
      if (s.tls === "mtls") out.push("  --tls-ca client-ca.crt --tls-require-client-cert \\");
    }
    if (s.persist !== "memory") out.push("  --data ./redis-data \\");
    if (s.persist === "aof-rdb") out.push("  --aof \\");
    if (s.role === "replica") {
      out.push("  --replicaof 127.0.0.1 6379 \\");
      if (s.auth === "on") out.push("  --masterauth 'change-me-strong-secret' \\");
    }
    if (s.auth === "on") out.push("  --requirepass 'change-me-strong-secret' \\");
    if (s.maxkeys !== "0") out.push("  --maxkeys " + s.maxkeys + " \\");
    if (s.maxmem !== "0") out.push("  --maxmem " + s.maxmem + " \\");
    if (s.memlimit !== "0") out.push("  --memory-limit " + s.memlimit + " \\");
    out.push("  --max-conns " + s.maxconns);
    return out.join("\n");
  }

  function buildResp(s) {
    const out = [];
    if (s.proto === "resp3") {
      out.push(isZh ? "# 1. RESP3 握手（HELLO 3）" : "# 1. RESP3 handshake (HELLO 3)", respArr(["HELLO", "3"]));
    } else {
      out.push(isZh ? "# 1. RESP2 鉴权 / 心跳帧" : "# 1. RESP2 auth / ping wire frame",
        s.auth === "on" ? respArr(["AUTH", "change-me-strong-secret"]) : respArr(["PING"]));
    }
    if (s.role === "replica") {
      out.push(isZh ? "\n# 2. 只读从节点检查与故障切换" : "\n# 2. Replica status & failover promotion",
        respArr(["INFO", "replication"]), respArr(["REPLICAOF", "NO", "ONE"]));
    } else {
      out.push(isZh ? "\n# 2. 管线写入（SIMD U8x16 扫描）" : "\n# 2. Pipelined write (SIMD U8x16 scanner)",
        respArr(["SET", "session:42", "ok", "EX", "60"]));
      if (s.persist === "aof-rdb") {
        out.push(isZh ? "\n# 3. AOF 重写 + LZ4/CRC32C RDB 快照" : "\n# 3. AOF rewrite + LZ4/CRC32C RDB",
          respArr(["BGREWRITEAOF"]), respArr(["BGSAVE"]));
      } else if (s.persist === "rdb") {
        out.push(isZh ? "\n# 3. LZ4 + 双 CRC32C RDB 快照" : "\n# 3. LZ4 + Dual-CRC32C RDB snapshot", respArr(["BGSAVE"]));
      } else {
        out.push(isZh ? "\n# 3. 跳表排行榜写入（O(log N)）" : "\n# 3. SkipList ZSet write (O(log N))",
          respArr(["ZADD", "scores", "250", "bob"]));
      }
    }
    return out.join("\n");
  }

  function render() {
    cliOut.querySelector("code").textContent = buildCli(st);
    respOut.querySelector("code").textContent = buildResp(st);
    presetWrap.querySelectorAll("[data-preset]").forEach((b) => {
      const on = b.dataset.preset === curPreset;
      b.classList.toggle("active", on);
      b.setAttribute("aria-checked", String(on));
    });
    document.querySelectorAll("[data-cfg-key]").forEach((b) => {
      b.classList.toggle("active", st[b.dataset.cfgKey] === b.dataset.cfgVal);
    });
    ["maxkeys", "maxmem", "memlimit", "maxconns"].forEach((id) => {
      const el = $("cfg-" + id);
      if (el) el.value = st[id];
    });

    const pills = [
      [1, isZh ? "100% 纯 Lin · 0 FFI" : "100% Pure Lin · 0 FFI"],
      [1, st.proto === "resp3" ? "RESP2 + RESP3 · 16 MiB cap" : "RESP2 Pipeline · 153.4 MB/s"],
      st.tls === "mtls"
        ? [1, isZh ? "Fail-closed TLS 1.3 + mTLS" : "Fail-closed TLS 1.3 + mTLS"]
        : st.tls === "tls13"
          ? [1, isZh ? "原生 TLS 1.3 (tls 0.5.4)" : "Native TLS 1.3 (tls 0.5.4)"]
          : [0, "smart-socket TCP"]
    ];
    if (st.auth === "on") pills.push([0, isZh ? "ConstantTimeEq AUTH · 10次/10s" : "ConstantTimeEq AUTH · 10/10s limit"]);
    pills.push(st.persist === "aof-rdb"
      ? [0, isZh ? "fsync+rename AOF + 双 CRC32C LZ4 RDB" : "fsync+rename AOF + Dual-CRC32C LZ4 RDB"]
      : st.persist === "rdb"
        ? [0, isZh ? "LZ4 + 双 CRC32C RDB 快照" : "LZ4 + Dual-CRC32C RDB"]
        : [0, isZh ? "纯内存 + 采样 LRU 淘汰" : "In-Memory + Sampled LRU"]);
    if (st.role === "replica") pills.push([0, isZh ? "PSYNC 1 MiB 积压 + READONLY" : "PSYNC 1 MiB Backlog + READONLY"]);

    if (pillsOut) {
      pillsOut.innerHTML = "";
      for (const [pure, txt] of pills) {
        const s = document.createElement("span");
        s.className = "cap-pill" + (pure ? " pure" : "");
        s.textContent = txt;
        pillsOut.appendChild(s);
      }
    }
    if (countOut) countOut.textContent = isZh ? pills.length + " 项运行时保障已激活" : pills.length + " runtime guarantees active";
    if (noteOut) {
      noteOut.textContent = isZh
        ? "所有生成参数严格对应 cmd/lin-redis/main.lin 实测 CLI 标志；慢订阅者与慢从节点由 smart-socket BackpressurePolicy.CloseSession 有界保护。"
        : "Every flag maps 1:1 to cmd/lin-redis/main.lin. Slow subscribers and replicas are bounded by smart-socket BackpressurePolicy.CloseSession.";
    }
  }

  presetWrap.querySelectorAll("[data-preset]").forEach((b) => {
    b.addEventListener("click", () => {
      if (PRESETS[b.dataset.preset]) { curPreset = b.dataset.preset; st = { ...PRESETS[curPreset] }; render(); }
    });
  });
  document.querySelectorAll("[data-cfg-key]").forEach((b) => {
    b.addEventListener("click", () => { st[b.dataset.cfgKey] = b.dataset.cfgVal; curPreset = ""; render(); });
  });
  ["maxkeys", "maxmem", "memlimit", "maxconns"].forEach((id) => {
    $("cfg-" + id)?.addEventListener("change", (e) => { st[id] = e.target.value; curPreset = ""; render(); });
  });
  $("resetCfgBtn")?.addEventListener("click", () => { curPreset = "durable"; st = { ...PRESETS.durable }; render(); });
  $("copyCliBtn")?.addEventListener("click", () => copyText(buildCli(st), $("copyCliBtn")));
  $("copyRespBtn")?.addEventListener("click", () => copyText(buildResp(st), $("copyRespBtn")));
  render();
})();
