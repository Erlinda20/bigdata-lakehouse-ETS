// CryptoWatch Dashboard — frontend logic
// Fetch /api/data tiap 30 detik, update semua panel + Chart.js.
// [Erlinda Annisa Zahra — 5027241108]: file ini dan seluruh rendering panel + chart.

const REFRESH_MS = 30_000;
let hourlyChart = null;

const fmt = {
  usd: n => (n == null ? "–" : "$" + Number(n).toLocaleString("en-US", { maximumFractionDigits: 2 })),
  idr: n => (n == null ? "–" : "Rp" + Number(n).toLocaleString("id-ID", { maximumFractionDigits: 0 })),
  pct: n => (n == null ? "–" : Number(n).toFixed(2) + "%"),
  time: iso => {
    if (!iso) return "–";
    try { return new Date(iso).toLocaleTimeString("id-ID", { hour: "2-digit", minute: "2-digit", second: "2-digit" }); }
    catch { return iso; }
  },
};

function setStatus(ok, text) {
  const dot = document.getElementById("status-dot");
  const txt = document.getElementById("status-text");
  dot.classList.remove("ok", "err");
  dot.classList.add(ok ? "ok" : "err");
  txt.textContent = text;
}

function setHealth(apiCount, rssCount, hasSpark) {
  const text = document.getElementById("health-text");
  const foot = document.getElementById("health-foot");
  if (apiCount > 0 && rssCount > 0 && hasSpark) {
    text.textContent = "All Systems Go";
    text.style.color = "var(--up)";
    foot.textContent = "kafka · hdfs · spark · dashboard";
  } else if (apiCount > 0 || rssCount > 0) {
    text.textContent = "Streaming";
    text.style.color = "var(--warn)";
    foot.textContent = hasSpark ? "spark batch ok · stream live" : "tunggu spark batch";
  } else {
    text.textContent = "Idle";
    text.style.color = "var(--muted)";
    foot.textContent = "menunggu producer mengirim event";
  }
}

function renderTicker(latest) {
  const inner = document.getElementById("ticker-inner");
  if (!inner || !latest || latest.length === 0) return;
  const items = latest.sort((a, b) => a.symbol.localeCompare(b.symbol)).map(row => {
    const sym = (row.symbol || "?").toUpperCase();
    const chg = row.change_24h ?? 0;
    const cls = chg >= 0 ? "t-up" : "t-down";
    const arrow = chg >= 0 ? "▲" : "▼";
    return `<span class="ticker-item"><span class="t-sym">${sym}</span>${fmt.usd(row.price_usd)} <span class="${cls}">${arrow}${Math.abs(chg).toFixed(2)}%</span></span>`;
  });
  // Duplikasi untuk loop mulus
  const html = [...items, ...items].join("");
  inner.innerHTML = html;
  const totalWidth = inner.scrollWidth / 2;
  inner.style.animation = "none";
  inner.offsetHeight;
  inner.style.animation = `scroll-ticker ${Math.max(20, totalWidth / 60)}s linear infinite`;
}

function renderPrices(latest) {
  const grid = document.getElementById("price-grid");
  if (!latest || latest.length === 0) {
    grid.innerHTML = `<div class="empty-state">⏳ Menunggu data live dari consumer…</div>`;
    return;
  }
  renderTicker(latest);
  grid.innerHTML = latest
    .sort((a, b) => a.symbol.localeCompare(b.symbol))
    .map(row => {
      const sym = (row.symbol || "?").toUpperCase();
      const cls = (row.change_24h ?? 0) >= 0 ? "up" : "down";
      const arrow = (row.change_24h ?? 0) >= 0 ? "▲" : "▼";
      const badgeCls = sym.toLowerCase().slice(0, 3);
      return `
        <div class="price-card">
          <div class="symbol-badge ${badgeCls}">${sym.slice(0, 3)}</div>
          <div class="price-body">
            <div class="price-top">
              <span class="price-sym">${sym}</span>
              <span class="price-usd">${fmt.usd(row.price_usd)}</span>
            </div>
            <div class="price-bottom">
              <span class="price-idr">${fmt.idr(row.price_idr)}</span>
              <span class="change-pill ${cls}">${arrow} ${fmt.pct(row.change_24h)}</span>
            </div>
          </div>
        </div>
      `;
    }).join("");
}

function renderStats(stats) {
  const tbody = document.getElementById("stats-body");
  if (!stats || stats.length === 0) {
    tbody.innerHTML = `<tr><td colspan="7" class="empty">Belum ada hasil Spark — jalankan spark/analysis.py</td></tr>`;
    return;
  }
  tbody.innerHTML = stats.map(r => {
    const cls = (r.avg_change_pct ?? 0) >= 0 ? "up" : "down";
    const arrow = (r.avg_change_pct ?? 0) >= 0 ? "▲" : "▼";
    return `<tr>
      <td><b>${r.symbol}</b></td>
      <td class="num">${r.n ?? "–"}</td>
      <td class="num">${fmt.usd(r.avg_usd)}</td>
      <td class="num">${fmt.usd(r.max_usd)}</td>
      <td class="num">${fmt.usd(r.min_usd)}</td>
      <td class="num">${r.stddev_usd ?? "–"}</td>
      <td class="num ${cls}">${arrow} ${fmt.pct(r.avg_change_pct)}</td>
    </tr>`;
  }).join("");
}

function renderHourlyChart(vol, news) {
  const ctx = document.getElementById("hourlyChart").getContext("2d");
  const isLight = document.documentElement.getAttribute("data-theme") === "light";

  const C = isLight ? {
    volLine:    "#b91c1c",
    volFill0:   "rgba(185,28,28,0.2)",
    volFill1:   "rgba(185,28,28,0.0)",
    volPoint:   "#b91c1c",
    pointBorder:"#eef2fa",
    bar:        "rgba(29,78,216,0.35)",
    barBorder:  "#1d4ed8",
    legend:     "#1e2d45",
    tooltipBg:  "rgba(255,255,255,0.97)",
    tooltipBdr: "rgba(100,130,200,0.3)",
    tooltipTitle:"#0a0f1e",
    tooltipBody:"#1e2d45",
    xTick:      "#4a5568",
    grid:       "rgba(100,130,200,0.1)",
    yTitle:     "#b91c1c",
    yTick:      "#b91c1c",
    y1Title:    "#1d4ed8",
    y1Tick:     "#1d4ed8",
  } : {
    volLine:    "#ff5f6d",
    volFill0:   "rgba(255,95,109,0.35)",
    volFill1:   "rgba(255,95,109,0.0)",
    volPoint:   "#ff5f6d",
    pointBorder:"#0a0e17",
    bar:        "rgba(122,167,255,0.55)",
    barBorder:  "#7aa7ff",
    legend:     "#e6edf6",
    tooltipBg:  "rgba(15,20,32,0.95)",
    tooltipBdr: "rgba(120,140,180,0.22)",
    tooltipTitle:"#e6edf6",
    tooltipBody:"#e6edf6",
    xTick:      "#8590a8",
    grid:       "rgba(120,140,180,0.06)",
    yTitle:     "#ff5f6d",
    yTick:      "#ff5f6d",
    y1Title:    "#7aa7ff",
    y1Tick:     "#7aa7ff",
  };

  const hours = Array.from({ length: 24 }, (_, h) => h);
  const volMap  = Object.fromEntries((vol  || []).map(r => [r.hour_utc, r.avg_abs_change_pct]));
  const newsMap = Object.fromEntries((news || []).map(r => [r.hour_utc, r.n_articles]));
  const volData  = hours.map(h => volMap[h]  ?? null);
  const newsData = hours.map(h => newsMap[h] ?? 0);

  const lineGrad = ctx.createLinearGradient(0, 0, 0, 280);
  lineGrad.addColorStop(0, C.volFill0);
  lineGrad.addColorStop(1, C.volFill1);

  const data = {
    labels: hours.map(h => h.toString().padStart(2, "0") + ":00"),
    datasets: [
      {
        type: "line",
        label: "Volatilitas (|change_24h| %)",
        data: volData,
        yAxisID: "y",
        borderColor: C.volLine,
        backgroundColor: lineGrad,
        borderWidth: 2.5,
        tension: 0.35,
        pointRadius: 3,
        pointBackgroundColor: C.volPoint,
        pointBorderColor: C.pointBorder,
        pointBorderWidth: 2,
        pointHoverRadius: 6,
        fill: true,
      },
      {
        type: "bar",
        label: "Jumlah Artikel RSS",
        data: newsData,
        yAxisID: "y1",
        backgroundColor: C.bar,
        borderColor: C.barBorder,
        borderWidth: 1,
        borderRadius: 4,
      },
    ],
  };

  const options = {
    responsive: true,
    maintainAspectRatio: false,
    interaction: { mode: "index", intersect: false },
    plugins: {
      legend: {
        labels: {
          color: C.legend,
          font: { family: "Inter", size: 12, weight: "600" },
          padding: 14,
          usePointStyle: true,
          pointStyle: "circle",
        }
      },
      tooltip: {
        mode: "index",
        backgroundColor: C.tooltipBg,
        borderColor: C.tooltipBdr,
        borderWidth: 1,
        titleColor: C.tooltipTitle,
        bodyColor: C.tooltipBody,
        titleFont: { family: "Inter", weight: "700" },
        bodyFont: { family: "JetBrains Mono", size: 12 },
        padding: 12,
        cornerRadius: 8,
      },
    },
    scales: {
      x: {
        ticks: { color: C.xTick, font: { family: "JetBrains Mono", size: 11 } },
        grid: { color: C.grid },
      },
      y: {
        type: "linear", position: "left",
        title: { display: true, text: "Volatilitas (%)", color: C.yTitle, font: { family: "Inter", weight: "600" } },
        ticks: { color: C.yTick, font: { family: "JetBrains Mono", size: 11 } },
        grid: { color: C.grid },
      },
      y1: {
        type: "linear", position: "right",
        title: { display: true, text: "Jumlah Artikel", color: C.y1Title, font: { family: "Inter", weight: "600" } },
        ticks: { color: C.y1Tick, precision: 0, font: { family: "JetBrains Mono", size: 11 } },
        grid: { drawOnChartArea: false },
      },
    },
  };

  if (hourlyChart) {
    hourlyChart.data = data;
    hourlyChart.options = options;
    hourlyChart.update();
  } else {
    hourlyChart = new Chart(ctx, { data, options });
  }
}

function renderMLlib(mllib) {
  const statsEl = document.getElementById("mllib-stats");
  const clustersEl = document.getElementById("mllib-clusters");
  if (!mllib || !mllib.linear_regression) {
    statsEl.innerHTML = `<span class="empty">Menunggu hasil MLlib…</span>`;
    clustersEl.innerHTML = "";
    return;
  }
  const lr = mllib.linear_regression || {};
  const km = mllib.kmeans || {};
  const slope = lr.slope_n_articles ?? 0;
  const slopeCls = slope >= 0 ? "up" : "down";

  statsEl.innerHTML = `
    <div class="cluster-title">Linear Regression</div>
    <div class="mllib-metric">
      <span class="label">Slope (artikel → volatilitas)</span>
      <span class="value ${slopeCls}">${slope.toFixed(4)}</span>
    </div>
    <div class="mllib-metric">
      <span class="label">R² (kekuatan korelasi)</span>
      <span class="value">${(lr.r2 ?? 0).toFixed(4)}</span>
    </div>
    <div class="mllib-metric">
      <span class="label">RMSE</span>
      <span class="value">${(lr.rmse ?? 0).toFixed(4)}</span>
    </div>
    <div class="mllib-metric">
      <span class="label">Intercept</span>
      <span class="value">${(lr.intercept ?? 0).toFixed(4)}</span>
    </div>
  `;

  const clusterStats = km.cluster_stats || [];
  const centers = km.cluster_centers || km.cluster_centers_scaled || [];
  const note = km.note || "";

  if (clusterStats.length > 0) {
    const regimeLabels = ["Tenang", "Moderat", "Bergejolak"];
    clustersEl.innerHTML = `
      <div class="cluster-title">K-Means (k=${km.k ?? "?"}) — Rezim Pasar</div>
      ${clusterStats.map((s, i) => `
        <div class="cluster-pill">
          <span class="pill-label">${regimeLabels[i] ?? "Cluster " + i} (${s.n_events} event)</span>
          <span class="pill-vals">$${Number(s.avg_price_usd).toLocaleString("en-US", {maximumFractionDigits:0})} · ${Number(s.avg_abs_change_pct).toFixed(3)}%</span>
        </div>
      `).join("")}
      ${note ? `<div style="font-size:10px;color:var(--muted);margin-top:8px">${note}</div>` : ""}
    `;
  } else if (centers.length > 0) {
    clustersEl.innerHTML = `
      <div class="cluster-title">K-Means (k=${km.k ?? "?"}) — Centroid</div>
      ${centers.map((c, i) => `
        <div class="cluster-pill">
          <span class="pill-label">Cluster ${i}</span>
          <span class="pill-vals">vol ${c[0].toFixed(2)}% · ${c[1].toFixed(1)} berita</span>
        </div>
      `).join("")}
    `;
  } else {
    clustersEl.innerHTML = `<div class="cluster-title">K-Means</div><span class="empty">–</span>`;
  }
}

function renderNews(items) {
  const ul = document.getElementById("news-list");
  const tag = document.getElementById("news-count-tag");
  if (!items || items.length === 0) {
    ul.innerHTML = `<li class="empty">Menunggu artikel RSS dari consumer…</li>`;
    if (tag) tag.textContent = "0 artikel";
    return;
  }
  if (tag) tag.textContent = `${items.length} artikel`;
  ul.innerHTML = items.map(a => {
    const src = (a.source || "rss").toLowerCase().replace(/[^a-z]/g, "");
    return `
      <li>
        <a href="${a.link}" target="_blank" rel="noopener noreferrer">${a.title || "(tanpa judul)"}</a>
        <div class="news-meta">
          <span class="source-badge ${src}">${a.source || "rss"}</span>
          ${a.published || fmt.time(a.timestamp)}
        </div>
      </li>
    `;
  }).join("");
}

async function refresh() {
  try {
    const res = await fetch("/api/data", { cache: "no-store" });
    if (!res.ok) throw new Error("HTTP " + res.status);
    const d = await res.json();

    const apiCount = d.live_api_count ?? 0;
    const rssCount = d.live_rss_count ?? 0;
    const hasSpark = !!(d.spark && d.spark.stats_per_coin && d.spark.stats_per_coin.length);

    document.getElementById("api-count").textContent = apiCount.toLocaleString();
    document.getElementById("rss-count").textContent = rssCount.toLocaleString();
    document.getElementById("last-update").textContent = fmt.time(new Date().toISOString());
    setHealth(apiCount, rssCount, hasSpark);

    renderPrices(d.latest_prices);
    renderStats(d.spark?.stats_per_coin);
    renderHourlyChart(d.spark?.volatility_by_hour, d.spark?.news_by_hour);
    renderMLlib(d.spark?.mllib);
    renderNews(d.top_news);

    setStatus(true, "live");
  } catch (e) {
    console.error(e);
    setStatus(false, "offline");
  }
}

// ── Theme toggle ─────────────────────────────
(function () {
  const html = document.documentElement;
  const btn  = document.getElementById("theme-toggle");
  const icon = document.getElementById("theme-icon");

  function applyTheme(t) {
    html.setAttribute("data-theme", t);
    if (icon) icon.textContent = t === "dark" ? "☀️" : "🌙";
    localStorage.setItem("cw-theme", t);
  }

  const saved = localStorage.getItem("cw-theme") ||
    (window.matchMedia("(prefers-color-scheme: light)").matches ? "light" : "dark");
  applyTheme(saved);

  if (btn) {
    btn.addEventListener("click", () => {
      applyTheme(html.getAttribute("data-theme") === "dark" ? "light" : "dark");
      // Re-render chart so colors update immediately
      if (hourlyChart) { hourlyChart.destroy(); hourlyChart = null; }
      refresh();
    });
  }
})();

refresh();
setInterval(refresh, REFRESH_MS);
