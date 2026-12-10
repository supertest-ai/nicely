// nicely iOS Home Screen Widget for Scriptable (https://scriptable.app)
//
// Shows every configured nicely build host in a single Small, Medium, or Large widget.
// Fetches each host's read-only GET /v1/status endpoint over your Tailscale tailnet
// (Scriptable's Request is not subject to browser CORS).
//
// Setup:
//   1. Edit HOSTS below with your tailnet status-http URLs.
//   2. Add a Scriptable widget to your iPhone Home Screen and select this script.
//   3. Make sure Tailscale is connected on your iPhone.
//   4. Tapping the widget opens the first host's live status page.

const HOSTS = [
  { name: "tkol", url: "https://tkol.bicorn-sirius.ts.net:9448" },
  { name: "orchestra", url: "https://orchestra.bicorn-sirius.ts.net:9448" },
];

const TIMEOUT_SECONDS = 5;
const REFRESH_MINUTES = 5;

// Light / dark adaptive palette matching the nicely status page.
const COLORS = {
  bg: Color.dynamic(new Color("#ffffff"), new Color("#14181f")),
  rowBg: Color.dynamic(new Color("#f4f6f9"), new Color("#1b212b")),
  track: Color.dynamic(new Color("#e2e7ee"), new Color("#262e3a")),
  text: Color.dynamic(new Color("#0f172a"), new Color("#f1f5f9")),
  text2: Color.dynamic(new Color("#475569"), new Color("#94a3b8")),
  muted: Color.dynamic(new Color("#64748b"), new Color("#64748b")),
  ours: Color.dynamic(new Color("#0891b2"), new Color("#38bdf8")),
  outside: Color.dynamic(new Color("#d97706"), new Color("#f59e0b")),
  good: Color.dynamic(new Color("#15803d"), new Color("#4ade80")),
  warn: Color.dynamic(new Color("#b45309"), new Color("#fbbf24")),
  bad: Color.dynamic(new Color("#dc2626"), new Color("#f87171")),
};

function normalizeHost(entry) {
  if (typeof entry === "string") {
    const clean = entry.replace(/\/+$/, "");
    let name = clean.replace(/^https?:\/\//, "").split(/[.:/]/)[0] || clean;
    return { name, url: clean };
  }
  const clean = String(entry.url || "").replace(/\/+$/, "");
  const name = entry.name || clean.replace(/^https?:\/\//, "").split(/[.:/]/)[0] || clean;
  return { name, url: clean };
}

async function fetchHost(entry) {
  const host = normalizeHost(entry);
  try {
    const req = new Request(`${host.url}/v1/status`);
    req.timeoutInterval = TIMEOUT_SECONDS;
    const data = await req.loadJSON();
    if (!data || typeof data.cpus_pool !== "number") {
      return { ...host, ok: false, error: "bad payload" };
    }
    return {
      ...host,
      name: data.host || host.name,
      ok: true,
      data,
    };
  } catch (err) {
    return {
      ...host,
      ok: false,
      error: "unreachable",
    };
  }
}

function dur(secs) {
  const s = Math.round(Math.max(0, Number(secs) || 0));
  if (s < 60) return `${s}s`;
  if (s < 3600) return `${Math.floor(s / 60)}m${String(s % 60).padStart(2, "0")}s`;
  return `${Math.floor(s / 3600)}h${String(Math.floor(s / 60) % 60).padStart(2, "0")}m`;
}

function pressureState(d) {
  if (d.mem_backstop) return { text: "BACKSTOP", color: COLORS.bad };
  const p = d.mem_pressure || "";
  if (p === "critical") return { text: p, color: COLORS.bad };
  if (p === "warn") return { text: p, color: COLORS.warn };
  if (p.startsWith("psi ")) {
    const pct = parseFloat(p.slice(4).replace("%", ""));
    if (!Number.isNaN(pct) && pct >= 10) return { text: p, color: COLORS.warn };
    return { text: p, color: COLORS.good };
  }
  return { text: p || "normal", color: p === "normal" || !p ? COLORS.good : COLORS.text2 };
}

function fullnessColor(used, budget) {
  const r = used / Math.max(budget, 1e-9);
  if (r >= 0.9) return COLORS.bad;
  if (r >= 0.75) return COLORS.warn;
  return COLORS.ours;
}

function drawBar(width, height, primaryFrac, primaryColor, rightFrac, rightColor) {
  const ctx = new DrawContext();
  ctx.size = new Size(width, height);
  ctx.opaque = false;
  ctx.respectScreenScale = true;

  const r = height / 2;
  const bgPath = new Path();
  bgPath.addRoundedRect(new Rect(0, 0, width, height), r, r);
  ctx.setFillColor(COLORS.track);
  ctx.addPath(bgPath);
  ctx.fillPath();

  const pClamped = Math.max(0, Math.min(1, primaryFrac || 0));
  if (pClamped > 0) {
    const pw = Math.max(height, Math.round(width * pClamped));
    const pPath = new Path();
    pPath.addRoundedRect(new Rect(0, 0, Math.min(width, pw), height), r, r);
    ctx.setFillColor(primaryColor);
    ctx.addPath(pPath);
    ctx.fillPath();
  }

  const rClamped = Math.max(0, Math.min(1 - pClamped, rightFrac || 0));
  if (rClamped > 0) {
    const rw = Math.max(height, Math.round(width * rClamped));
    const rx = Math.max(0, width - rw);
    const rPath = new Path();
    rPath.addRoundedRect(new Rect(rx, 0, Math.min(width, rw), height), r, r);
    ctx.setFillColor(rightColor);
    ctx.addPath(rPath);
    ctx.fillPath();
  }

  return ctx.getImage();
}

function formatTime(date) {
  const hh = String(date.getHours()).padStart(2, "0");
  const mm = String(date.getMinutes()).padStart(2, "0");
  return `${hh}:${mm}`;
}

function addDot(stack, color, size) {
  const dot = stack.addText("●");
  dot.font = Font.systemFont(size);
  dot.textColor = color;
}

function buildSmall(widget, results) {
  widget.setPadding(11, 12, 11, 12);

  const head = widget.addStack();
  head.layoutHorizontally();
  head.centerAlignContent();
  const title = head.addText("nicely");
  title.font = Font.boldSystemFont(13);
  title.textColor = COLORS.text;
  head.addSpacer();
  const ts = head.addText(formatTime(new Date()));
  ts.font = Font.mediumMonospacedSystemFont(10);
  ts.textColor = COLORS.muted;

  widget.addSpacer(6);

  const maxHosts = Math.min(results.length, 3);
  for (let i = 0; i < maxHosts; i++) {
    if (i > 0) widget.addSpacer(6);
    const r = results[i];

    const row = widget.addStack();
    row.layoutVertically();
    row.spacing = 2;

    const top = row.addStack();
    top.layoutHorizontally();
    top.centerAlignContent();
    top.spacing = 4;

    if (!r.ok) {
      addDot(top, COLORS.bad, 8);
      const name = top.addText(r.name);
      name.font = Font.semiboldSystemFont(12);
      name.textColor = COLORS.text;
      name.lineLimit = 1;
      top.addSpacer();

      const msg = row.addText("offline · Tailscale?");
      msg.font = Font.systemFont(10);
      msg.textColor = COLORS.bad;
      msg.lineLimit = 1;
      continue;
    }

    const d = r.data;
    const p = pressureState(d);
    addDot(top, d.mem_backstop ? COLORS.bad : COLORS.good, 8);
    const name = top.addText(r.name);
    name.font = Font.semiboldSystemFont(12);
    name.textColor = COLORS.text;
    name.lineLimit = 1;
    top.addSpacer();

    if (d.running > 0 || d.queued > 0) {
      const rq = top.addText(d.queued > 0 ? `${d.running}r·${d.queued}q` : `${d.running}r`);
      rq.font = Font.mediumMonospacedSystemFont(10);
      rq.textColor = COLORS.ours;
    } else {
      const idle = top.addText("idle");
      idle.font = Font.systemFont(10);
      idle.textColor = COLORS.muted;
    }

    // Compact CPU + MEM bars side by side.
    const nominal = Math.max(1, d.cpus_nominal || 1);
    const cpuFrac = d.cpus_used / nominal;
    const outsideFrac = Math.max(0, nominal - Math.max(d.cpus_pool, d.cpus_used)) / nominal;
    const memFrac = d.mem_reserved_mb / Math.max(1, d.mem_budget_mb || 1);
    const memColor = fullnessColor(d.mem_reserved_mb, d.mem_budget_mb);

    const gauges = row.addStack();
    gauges.layoutHorizontally();
    gauges.centerAlignContent();
    gauges.spacing = 6;

    const cCol = gauges.addStack();
    cCol.layoutVertically();
    cCol.spacing = 2;
    const cTxt = cCol.addText(`C ${d.cpus_used}/${d.cpus_pool}`);
    cTxt.font = Font.mediumMonospacedSystemFont(9.5);
    cTxt.textColor = COLORS.text2;
    cTxt.lineLimit = 1;
    const cImg = cCol.addImage(drawBar(58, 4, cpuFrac, COLORS.ours, outsideFrac, COLORS.outside));
    cImg.imageSize = new Size(58, 4);

    const mCol = gauges.addStack();
    mCol.layoutVertically();
    mCol.spacing = 2;
    const mTxt = mCol.addText(
      `M ${(d.mem_reserved_mb / 1000).toFixed(0)}/${(d.mem_budget_mb / 1000).toFixed(0)}G`
    );
    mTxt.font = Font.mediumMonospacedSystemFont(9.5);
    mTxt.textColor = memColor === COLORS.ours ? COLORS.text2 : memColor;
    mTxt.lineLimit = 1;
    const mImg = mCol.addImage(drawBar(58, 4, memFrac, memColor, 0, COLORS.track));
    mImg.imageSize = new Size(58, 4);

    if (d.mem_backstop) {
      const b = row.addText(p.text);
      b.font = Font.boldSystemFont(9);
      b.textColor = p.color;
    }
  }

  widget.addSpacer();
}

function buildMediumOrLarge(widget, results, isLarge) {
  widget.setPadding(12, 14, 12, 14);

  let totalRun = 0;
  let totalQueue = 0;
  let offline = 0;
  for (const r of results) {
    if (!r.ok) {
      offline++;
    } else {
      totalRun += r.data.running || 0;
      totalQueue += r.data.queued || 0;
    }
  }

  const head = widget.addStack();
  head.layoutHorizontally();
  head.centerAlignContent();
  head.spacing = 6;

  const title = head.addText("nicely");
  title.font = Font.boldSystemFont(14);
  title.textColor = COLORS.text;

  const bits = [];
  if (totalRun > 0) bits.push(`${totalRun} running`);
  if (totalQueue > 0) bits.push(`${totalQueue} queued`);
  if (offline > 0) bits.push(`${offline} offline`);
  const summary = head.addText(bits.length > 0 ? bits.join(" · ") : "all idle");
  summary.font = Font.systemFont(11.5);
  summary.textColor = offline > 0 ? COLORS.warn : COLORS.text2;
  summary.lineLimit = 1;

  head.addSpacer();
  const ts = head.addText(formatTime(new Date()));
  ts.font = Font.mediumMonospacedSystemFont(10.5);
  ts.textColor = COLORS.muted;

  widget.addSpacer(8);

  const maxHosts = isLarge ? Math.min(results.length, 5) : Math.min(results.length, 2);
  const barWidth = isLarge ? 132 : 126;

  for (let i = 0; i < maxHosts; i++) {
    if (i > 0) widget.addSpacer(isLarge ? 8 : 6);
    const r = results[i];

    const card = widget.addStack();
    card.layoutVertically();
    card.backgroundColor = COLORS.rowBg;
    card.cornerRadius = 10;
    card.setPadding(7, 9, 7, 9);
    card.spacing = isLarge ? 5 : 4;

    const top = card.addStack();
    top.layoutHorizontally();
    top.centerAlignContent();
    top.spacing = 5;

    if (!r.ok) {
      addDot(top, COLORS.bad, 8);
      const name = top.addText(r.name);
      name.font = Font.semiboldSystemFont(13);
      name.textColor = COLORS.text;
      name.lineLimit = 1;
      top.addSpacer();
      const status = top.addText("unreachable");
      status.font = Font.semiboldSystemFont(10.5);
      status.textColor = COLORS.bad;

      const hint = card.addText("Could not reach /v1/status — check Tailscale");
      hint.font = Font.systemFont(10.5);
      hint.textColor = COLORS.muted;
      hint.lineLimit = 1;
      continue;
    }

    const d = r.data;
    const p = pressureState(d);
    addDot(top, d.mem_backstop ? COLORS.bad : COLORS.good, 8);

    const name = top.addText(r.name);
    name.font = Font.semiboldSystemFont(13);
    name.textColor = COLORS.text;
    name.lineLimit = 1;

    const rqText =
      d.running === 0 && d.queued === 0
        ? "idle"
        : d.queued > 0
          ? `${d.running} run · ${d.queued} q`
          : `${d.running} run`;
    const rq = top.addText(rqText);
    rq.font = Font.mediumMonospacedSystemFont(11);
    rq.textColor = d.running > 0 || d.queued > 0 ? COLORS.ours : COLORS.muted;
    rq.lineLimit = 1;

    top.addSpacer();

    const pBadge = top.addText(p.text);
    pBadge.font = d.mem_backstop ? Font.boldSystemFont(10) : Font.mediumSystemFont(10.5);
    pBadge.textColor = p.color;
    pBadge.lineLimit = 1;

    // Two gauges side by side: CPU and MEM.
    const nominal = Math.max(1, d.cpus_nominal || 1);
    const cpuFrac = d.cpus_used / nominal;
    const outsideFrac = Math.max(0, nominal - Math.max(d.cpus_pool, d.cpus_used)) / nominal;
    const memFrac = d.mem_reserved_mb / Math.max(1, d.mem_budget_mb || 1);
    const memColor = fullnessColor(d.mem_reserved_mb, d.mem_budget_mb);

    const gauges = card.addStack();
    gauges.layoutHorizontally();
    gauges.centerAlignContent();
    gauges.spacing = 10;

    // CPU column
    const cpuCol = gauges.addStack();
    cpuCol.layoutVertically();
    cpuCol.spacing = 3;
    const cpuLabel =
      d.cpus_pool < d.cpus_nominal
        ? `CPU ${d.cpus_used}/${d.cpus_pool} (${d.cpus_nominal})`
        : `CPU ${d.cpus_used}/${d.cpus_pool}`;
    const cTxt = cpuCol.addText(cpuLabel);
    cTxt.font = Font.mediumMonospacedSystemFont(10.5);
    cTxt.textColor = COLORS.text2;
    cTxt.lineLimit = 1;
    const cBar = cpuCol.addImage(drawBar(barWidth, 5, cpuFrac, COLORS.ours, outsideFrac, COLORS.outside));
    cBar.imageSize = new Size(barWidth, 5);

    // MEM column
    const memCol = gauges.addStack();
    memCol.layoutVertically();
    memCol.spacing = 3;
    const mTxt = memCol.addText(
      `MEM ${(d.mem_reserved_mb / 1000).toFixed(1)}/${(d.mem_budget_mb / 1000).toFixed(1)}G`
    );
    mTxt.font = Font.mediumMonospacedSystemFont(10.5);
    mTxt.textColor = memColor === COLORS.ours ? COLORS.text2 : memColor;
    mTxt.lineLimit = 1;
    const mBar = memCol.addImage(drawBar(barWidth, 5, memFrac, memColor, 0, COLORS.track));
    mBar.imageSize = new Size(barWidth, 5);

    if (isLarge) {
      const meta = [];
      meta.push(`load ${(Number(d.load1) || 0).toFixed(1)}`);
      meta.push(`${(d.mem_avail_mb / 1000).toFixed(1)}G free`);
      if (d.cpus_pool < d.cpus_nominal) {
        meta.push(`competing ${(Number(d.cpus_competing) || 0).toFixed(1)}`);
      }
      if (d.queued > 0 && d.queue_oldest_age_s > 0) {
        meta.push(`oldest q ${dur(d.queue_oldest_age_s)}`);
      }
      const metaLine = card.addText(meta.join(" · "));
      metaLine.font = Font.monospacedDigitSystemFont(10);
      metaLine.textColor = COLORS.muted;
      metaLine.lineLimit = 1;
    }
  }

  widget.addSpacer();
}

async function main() {
  const results = await Promise.all(HOSTS.map(fetchHost));

  const widget = new ListWidget();
  widget.backgroundColor = COLORS.bg;
  widget.refreshAfterDate = new Date(Date.now() + REFRESH_MINUTES * 60 * 1000);

  if (HOSTS.length > 0) {
    const first = normalizeHost(HOSTS[0]);
    widget.url = `${first.url}/`;
  }

  const family = config.widgetFamily || "medium";
  if (family === "small") {
    buildSmall(widget, results);
  } else {
    buildMediumOrLarge(widget, results, family === "large");
  }

  if (config.runsInWidget) {
    Script.setWidget(widget);
  } else {
    await widget.presentMedium();
  }
  Script.complete();
}

await main();
