"""Data aggregation, system load telemetry, and live dashboard HTML renderer."""

from __future__ import annotations

from collections import Counter, defaultdict
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import threading
import time
from typing import Any

import numpy as np
import pandas as pd
import redis

from src.config import Config


def _read_linux_proc_mem() -> dict[str, float | None]:
    rss_mb: float | None = None
    host_used_mb: float | None = None
    host_total_mb: float | None = None
    host_mem_pct: float | None = None

    status_path = Path("/proc/self/status")
    if status_path.exists():
        for line in status_path.read_text(encoding="utf-8", errors="ignore").splitlines():
            if line.startswith("VmRSS:"):
                parts = line.split()
                if len(parts) >= 2 and parts[1].isdigit():
                    rss_mb = round(int(parts[1]) / 1024.0, 2)
                break

    meminfo_path = Path("/proc/meminfo")
    if meminfo_path.exists():
        vals: dict[str, int] = {}
        for line in meminfo_path.read_text(encoding="utf-8", errors="ignore").splitlines():
            parts = line.split(":")
            if len(parts) == 2:
                num_parts = parts[1].strip().split()
                if num_parts and num_parts[0].isdigit():
                    vals[parts[0]] = int(num_parts[0])
        total_kb = vals.get("MemTotal")
        avail_kb = vals.get("MemAvailable")
        if total_kb and avail_kb is not None and total_kb > 0:
            used_kb = max(total_kb - avail_kb, 0)
            host_total_mb = round(total_kb / 1024.0, 1)
            host_used_mb = round(used_kb / 1024.0, 1)
            host_mem_pct = round((used_kb / total_kb) * 100.0, 1)

    return {
        "process_rss_mb": rss_mb,
        "host_mem_used_mb": host_used_mb,
        "host_mem_total_mb": host_total_mb,
        "host_mem_pct": host_mem_pct,
    }


def collect_system_metrics(cfg: Config, redis_client: Any = None) -> dict[str, Any]:
    """Collect live process, host, and Redis broker load metrics."""
    mem = _read_linux_proc_mem()
    cpu_load_1m: float | None = None
    if hasattr(os, "getloadavg"):
        try:
            cpu_load_1m = round(float(os.getloadavg()[0]), 2)
        except OSError:
            cpu_load_1m = None

    redis_stats: dict[str, Any] = {
        "connected": False,
        "host": f"{cfg.redis_host}:{cfg.redis_port}",
        "raw_stream_len": None,
        "dlq_stream_len": None,
        "used_memory_mb": None,
        "ops_per_sec": None,
        "connected_clients": None,
        "pending": 0,
        "lag": 0,
    }

    client = redis_client
    try:
        if client is None:
            client = redis.Redis(
                host=cfg.redis_host,
                port=cfg.redis_port,
                db=cfg.redis_db,
                decode_responses=True,
                socket_connect_timeout=0.5,
                socket_timeout=0.5,
            )
        client.ping()
        redis_stats["connected"] = True
        redis_stats["raw_stream_len"] = int(client.xlen(cfg.stream_key))
        redis_stats["dlq_stream_len"] = int(client.xlen(cfg.dlq_stream_key))

        if hasattr(client, "info"):
            mem_info = client.info("memory")
            stats_info = client.info("stats")
            client_info = client.info("clients")
            if "used_memory" in mem_info:
                redis_stats["used_memory_mb"] = round(float(mem_info["used_memory"]) / (1024.0 * 1024.0), 2)
            if "instantaneous_ops_per_sec" in stats_info:
                redis_stats["ops_per_sec"] = int(stats_info["instantaneous_ops_per_sec"])
            if "connected_clients" in client_info:
                redis_stats["connected_clients"] = int(client_info["connected_clients"])

        if hasattr(client, "xinfo_groups"):
            try:
                groups = client.xinfo_groups(cfg.stream_key)
                for g in groups:
                    if g.get("name") == cfg.consumer_group:
                        redis_stats["pending"] = int(g.get("pending", 0) or 0)
                        lag_val = g.get("lag")
                        redis_stats["lag"] = int(lag_val) if lag_val is not None else 0
                        break
            except redis.exceptions.ResponseError:
                pass
    except Exception as exc:
        redis_stats["error"] = str(exc)

    return {
        "process": {
            "cpu_count": os.cpu_count(),
            "cpu_load_1m": cpu_load_1m,
            "process_cpu_s": round(time.process_time(), 2),
            **mem,
        },
        "redis": redis_stats,
    }


_SCORED_CACHE_LOCK = threading.Lock()
_SCORED_CACHE: tuple[tuple[str, int, int], dict[str, Any]] | None = None


def _summarize_scored_csv(path: Path) -> dict[str, Any]:
    global _SCORED_CACHE
    empty: dict[str, Any] = {
        "exists": False,
        "total": 0,
        "flagged_count": 0,
        "flagged_rate": 0.0,
        "quantiles": {},
        "histogram": [],
        "top_accounts": [],
        "top_sessions": [],
    }
    if not path.exists():
        return empty
    stat = path.stat()
    if stat.st_size <= 0:
        return empty

    cache_key = (str(path), stat.st_mtime_ns, stat.st_size)
    with _SCORED_CACHE_LOCK:
        if _SCORED_CACHE is not None and _SCORED_CACHE[0] == cache_key:
            return _SCORED_CACHE[1]

    df = pd.read_csv(path)
    summary: dict[str, Any] = {**empty, "exists": True, "total": int(len(df))}
    if len(df) > 0:
        scores = df["risk_score"].astype(float)
        flagged_mask = scores >= 0.5
        summary["flagged_count"] = int(flagged_mask.sum())
        summary["flagged_rate"] = round(float(flagged_mask.mean()), 4)
        summary["quantiles"] = {
            "min": round(float(scores.min()), 4),
            "median": round(float(scores.median()), 4),
            "p90": round(float(scores.quantile(0.90)), 4),
            "p95": round(float(scores.quantile(0.95)), 4),
            "max": round(float(scores.max()), 4),
        }

        counts, edges = np.histogram(scores.to_numpy(), bins=np.linspace(0.0, 1.0, 11))
        summary["histogram"] = [
            {"label": f"{edges[i]:.1f}-{edges[i + 1]:.1f}", "count": int(counts[i])}
            for i in range(len(counts))
        ]

        acct_df = (
            df.assign(flagged=flagged_mask.astype(int))
            .groupby("account_id", as_index=False)
            .agg(
                sessions=("session_id", "count"),
                mean_score=("risk_score", "mean"),
                max_score=("risk_score", "max"),
                flagged=("flagged", "sum"),
            )
            .sort_values("mean_score", ascending=False)
            .head(10)
        )
        summary["top_accounts"] = [
            {
                "account_id": str(r["account_id"]),
                "sessions": int(r["sessions"]),
                "mean_score": round(float(r["mean_score"]), 4),
                "max_score": round(float(r["max_score"]), 4),
                "flagged": int(r["flagged"]),
            }
            for _, r in acct_df.iterrows()
        ]

        top_sess = df.sort_values("risk_score", ascending=False).head(50)
        summary["top_sessions"] = [
            {
                "session_id": str(r["session_id"]),
                "account_id": str(r["account_id"]),
                "event_ts": str(r["event_ts"]),
                "risk_score": round(float(r["risk_score"]), 6),
                "top_reasons": "" if pd.isna(r.get("top_reasons")) else str(r.get("top_reasons", "")),
                "model_version": str(r.get("model_version", "")),
            }
            for _, r in top_sess.iterrows()
        ]

    with _SCORED_CACHE_LOCK:
        _SCORED_CACHE = (cache_key, summary)
    return summary


def build_dashboard_payload(cfg: Config, redis_client: Any = None) -> dict[str, Any]:
    """Aggregate scored outputs, grouped DLQ records, model metadata, and live system load."""
    model_meta: dict[str, Any] = {}
    if cfg.model_meta_path.exists():
        model_meta = json.loads(cfg.model_meta_path.read_text(encoding="utf-8"))

    scored_summary = _summarize_scored_csv(cfg.output_scored_path)

    dlq_entries: list[dict[str, Any]] = []
    if cfg.output_dlq_path.exists() and cfg.output_dlq_path.stat().st_size > 0:
        for line in cfg.output_dlq_path.read_text(encoding="utf-8").splitlines():
            if line.strip():
                dlq_entries.append(json.loads(line))

    by_category = dict(Counter(e.get("error_category", "unknown") for e in dlq_entries))
    fields_by_cat: dict[str, dict[str, int]] = defaultdict(dict)
    grouped_field_counts: dict[str, Counter[str]] = defaultdict(Counter)
    for entry in dlq_entries:
        cat = str(entry.get("error_category", "unknown"))
        fld = str(entry.get("field", "unknown"))
        grouped_field_counts[cat][fld] += 1
    for cat, counter in grouped_field_counts.items():
        fields_by_cat[cat] = dict(counter)

    sys_metrics = collect_system_metrics(cfg, redis_client=redis_client)

    return {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "redis": sys_metrics["redis"],
        "system": sys_metrics["process"],
        "model": model_meta,
        "scored": scored_summary,
        "dlq": {
            "total": len(dlq_entries),
            "by_category": by_category,
            "fields_by_category": dict(fields_by_cat),
            "entries": dlq_entries,
        },
    }


def render_dashboard_html(payload: dict[str, Any]) -> str:
    """Render live web dashboard HTML with system load observability and grouped DLQ."""
    data_json = json.dumps(payload, ensure_ascii=False).replace("</", "<\\/")

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>Session Risk Pipeline — Live Dashboard</title>
<style>
  :root {{
    --bg: #0b1020; --card: #121a2e; --border: #24304d;
    --text: #e6ecf7; --muted: #8fa0bf; --accent: #4f8cff;
    --danger: #ff5c77; --warn: #f5b942; --ok: #2bd48f;
  }}
  * {{ box-sizing: border-box; }}
  body {{
    margin: 0; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
    background: var(--bg); color: var(--text); line-height: 1.45;
  }}
  header {{
    display: flex; flex-wrap: wrap; gap: 12px; align-items: center; justify-content: space-between;
    padding: 16px 24px; border-bottom: 1px solid var(--border); background: #0f1629;
  }}
  h1 {{ margin: 0; font-size: 18px; font-weight: 600; }}
  .sub {{ font-size: 12px; color: var(--muted); }}
  .controls {{ display: flex; gap: 10px; align-items: center; flex-wrap: wrap; }}
  .badge {{
    font-size: 12px; padding: 4px 10px; border-radius: 999px;
    background: #1b2744; border: 1px solid var(--border); color: var(--muted);
  }}
  .badge.ok {{ color: var(--ok); border-color: rgba(43,212,143,0.4); }}
  .badge.err {{ color: var(--danger); border-color: rgba(255,92,119,0.4); }}
  .btn {{
    background: var(--accent); color: #fff; border: 0; border-radius: 8px;
    padding: 8px 14px; font-size: 13px; font-weight: 600; cursor: pointer;
  }}
  .btn:disabled {{ opacity: 0.55; cursor: not-allowed; }}
  main {{ max-width: 1260px; margin: 0 auto; padding: 20px 24px 48px; }}
  .grid-4 {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(210px, 1fr)); gap: 14px; margin-bottom: 16px; }}
  .grid-2 {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(360px, 1fr)); gap: 16px; margin-bottom: 16px; }}
  .card {{
    background: var(--card); border: 1px solid var(--border); border-radius: 12px; padding: 16px;
  }}
  .kpi-label {{ font-size: 11px; color: var(--muted); text-transform: uppercase; letter-spacing: 0.04em; }}
  .kpi-val {{ font-size: 26px; font-weight: 700; margin-top: 4px; font-variant-numeric: tabular-nums; }}
  .kpi-note {{ font-size: 12px; color: var(--muted); margin-top: 2px; }}
  h2 {{ margin: 0 0 12px; font-size: 15px; font-weight: 600; }}
  .tabs {{ display: flex; gap: 8px; margin-bottom: 12px; flex-wrap: wrap; }}
  .tab {{
    background: #17213a; border: 1px solid var(--border); color: var(--muted);
    padding: 7px 13px; border-radius: 8px; cursor: pointer; font-size: 13px;
  }}
  .tab.active {{ background: var(--accent); color: #fff; border-color: var(--accent); }}
  .group-pills {{ display: flex; gap: 8px; flex-wrap: wrap; margin-bottom: 12px; }}
  .group-pill {{
    background: #161f38; border: 1px solid var(--border); color: var(--text);
    padding: 5px 11px; border-radius: 999px; font-size: 12px; cursor: pointer;
  }}
  .group-pill.active {{ border-color: var(--warn); background: rgba(245,185,66,0.16); color: var(--warn); }}
  table {{ width: 100%; border-collapse: collapse; font-size: 13px; }}
  th, td {{ text-align: left; padding: 8px 10px; border-bottom: 1px solid var(--border); }}
  td {{ vertical-align: top; }}
  .dlq-table {{ table-layout: fixed; }}
  .dlq-table th:nth-child(1) {{ width: 110px; }}
  .dlq-table th:nth-child(2) {{ width: 205px; }}
  .dlq-table th:nth-child(3) {{ width: 155px; }}
  .dlq-table td {{ overflow-wrap: anywhere; }}
  th {{ color: var(--muted); font-weight: 600; font-size: 12px; }}
  tr:hover td {{ background: rgba(255,255,255,0.02); }}
  .pill {{
    display: inline-block; padding: 2px 8px; border-radius: 999px; font-size: 11px; font-weight: 600;
  }}
  .pill-high {{ background: rgba(255,92,119,0.18); color: var(--danger); }}
  .pill-low {{ background: rgba(43,212,143,0.16); color: var(--ok); }}
  .pill-warn {{ background: rgba(245,185,66,0.18); color: var(--warn); }}
  .pill-field {{ background: rgba(79,140,255,0.16); color: var(--accent); }}
  input[type="text"] {{
    background: #0d1426; border: 1px solid var(--border); color: var(--text);
    padding: 7px 11px; border-radius: 8px; font-size: 13px; width: 260px; max-width: 100%;
  }}
  pre {{
    margin: 6px 0 0; padding: 10px 12px; background: #0a0f1d; border: 1px solid var(--border);
    border-radius: 8px; font-size: 11px; line-height: 1.45; overflow-x: auto; color: #b9c8e4;
    white-space: pre-wrap; word-break: break-word; overflow-wrap: anywhere; max-width: 100%;
  }}
  .json-key {{ color: #7dd3fc; }}
  .json-str {{ color: #86efac; }}
  .json-num {{ color: #fcd34d; }}
  .json-err-line {{
    display: inline-block; width: 100%; background: rgba(255,92,119,0.16);
    border-left: 2px solid var(--danger); padding-left: 5px; margin-left: -7px; border-radius: 3px;
  }}
  .bar-row {{ display: flex; align-items: center; gap: 10px; margin: 6px 0; font-size: 12px; }}
  .bar-label {{ width: 155px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; color: var(--muted); }}
  .bar-track {{ flex: 1; background: #0b1120; height: 12px; border-radius: 6px; overflow: hidden; }}
  .bar-fill {{ height: 100%; border-radius: 6px; }}
  .bar-num {{ width: 64px; text-align: right; font-variant-numeric: tabular-nums; }}
  .sys-grid {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(170px, 1fr)); gap: 10px; }}
  .sys-box {{ background: #0e1528; border: 1px solid var(--border); border-radius: 8px; padding: 10px 12px; }}
  .sys-val {{ font-size: 18px; font-weight: 700; margin-top: 2px; font-variant-numeric: tabular-nums; }}
  #statusBanner {{
    display: none; margin-bottom: 14px; padding: 10px 14px; border-radius: 8px;
    background: #17233f; border: 1px solid var(--accent); font-size: 13px;
  }}
</style>
</head>
<body>
<header>
  <div>
    <h1>Session Risk Scoring Pipeline <span class="badge ok">LIVE DASHBOARD</span></h1>
    <div class="sub" id="metaLine">Loading...</div>
  </div>
  <div class="controls">
    <span class="badge" id="redisBadge">Redis: checking...</span>
    <button id="replayBtn" class="btn" onclick="triggerReplay()">&#9654; Run Stream Replay</button>
  </div>
</header>
<main>
  <div id="statusBanner"></div>
  <div class="grid-4" id="kpiGrid"></div>

  <div class="card" style="margin-bottom:16px;">
    <div style="display:flex;justify-content:space-between;align-items:center;gap:10px;flex-wrap:wrap;margin-bottom:10px;">
      <h2 style="margin:0;">System Load &amp; Stream Telemetry</h2>
      <span class="sub" id="telemetryNote">Auto-refreshing every 1.5s</span>
    </div>
    <div class="sys-grid" id="sysGrid"></div>
    <div id="sparkWrap" style="margin-top:12px;"></div>
  </div>

  <div class="grid-2">
    <div class="card">
      <h2>Risk Score Distribution (10 Bins)</h2>
      <div id="histChart"></div>
    </div>
    <div class="card">
      <h2>Top 10 Stream Accounts by Mean Risk Score</h2>
      <div id="acctChart"></div>
    </div>
  </div>

  <div class="card">
    <div style="display:flex;justify-content:space-between;align-items:center;gap:10px;flex-wrap:wrap;margin-bottom:10px;">
      <div class="tabs">
        <button class="tab active" onclick="switchTab('sessions', this)">High-Risk Sessions</button>
        <button class="tab" onclick="switchTab('dlq', this)">DLQ Malformed Records</button>
        <button class="tab" onclick="switchTab('model', this)">Model &amp; Group-CV</button>
      </div>
      <input type="text" id="searchBox" placeholder="Filter session_id / account_id / field..." oninput="renderTables()" />
    </div>
    <div id="tabContent"></div>
  </div>
</main>

<script>
let STATE = {data_json};
let ACTIVE_TAB = "sessions";
let DLQ_CAT_FILTER = "ALL";
const OPEN_DLQ_RECORDS = new Set();
let POLL_MS = 1500;
let POLL_TIMER = null;

function esc(s) {{
  return String(s ?? "").replace(/[&<>"']/g, c => ({{'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}}[c]));
}}

function fmtNum(v, suffix = "") {{
  return (v === null || v === undefined) ? "n/a" : `${{v}}${{suffix}}`;
}}

function switchTab(name, el) {{
  ACTIVE_TAB = name;
  document.querySelectorAll(".tab").forEach(b => b.classList.remove("active"));
  if (el) el.classList.add("active");
  document.getElementById("searchBox").style.display = name === "model" ? "none" : "inline-block";
  renderTables();
}}

function setDlqCategory(cat) {{
  DLQ_CAT_FILTER = cat;
  renderTables();
}}

function toggleDlqRecord(el) {{
  const sid = el.dataset.sid || "";
  if (el.open) OPEN_DLQ_RECORDS.add(sid);
  else OPEN_DLQ_RECORDS.delete(sid);
}}

function formatRawRecordHtml(raw, badField) {{
  let obj = raw;
  if (raw && typeof raw === "object" && !Array.isArray(raw)) {{
    obj = {{ ...raw }};
    if (typeof obj.sensor_payload === "string") {{
      try {{ obj.sensor_payload = JSON.parse(obj.sensor_payload); }} catch (_e) {{}}
    }}
  }}
  const pretty = JSON.stringify(obj, null, 2) || "";
  const rootField = badField ? String(badField).split(".")[0] : "";
  const errPrefix = rootField ? `"${{rootField}}":` : "";
  return pretty.split("\\n").map(line => {{
    const trimmed = line.trimStart();
    let html = esc(line).replace(
      /^(\\s*)(&quot;[^&]*?&quot;)(\\s*:)(.*)$/,
      (_m, indent, key, colon, rest) => {{
        const styledRest = rest.replace(
          /^(\\s*)(&quot;.*&quot;|true|false|null|-?\\d+(?:\\.\\d+)?(?:[eE][+-]?\\d+)?)(,?)$/,
          (_m2, sp, val, comma) => {{
            const cls = val.startsWith("&quot;") ? "json-str" : "json-num";
            return `${{sp}}<span class="${{cls}}">${{val}}</span>${{comma}}`;
          }}
        );
        return `${{indent}}<span class="json-key">${{key}}</span>${{colon}}${{styledRest}}`;
      }}
    );
    if (errPrefix && trimmed.startsWith(errPrefix)) {{
      html = `<span class="json-err-line">${{html}}</span>`;
    }}
    return html;
  }}).join("\\n");
}}

function renderSparkline(history) {{
  if (!history || history.length < 2) {{
    return `<div class="sub">Throughput &amp; lag timeline will appear as samples accumulate...</div>`;
  }}
  const w = 780, h = 64, pad = 6;
  const maxTp = Math.max(10, ...history.map(p => p.throughput_msg_s || 0));
  const maxLag = Math.max(1, ...history.map(p => (p.pending || 0) + (p.lag || 0)));
  const ptsTp = history.map((p, i) => {{
    const x = pad + (i / (history.length - 1)) * (w - 2 * pad);
    const y = h - pad - ((p.throughput_msg_s || 0) / maxTp) * (h - 2 * pad);
    return `${{x.toFixed(1)}},${{y.toFixed(1)}}`;
  }}).join(" ");
  const ptsLag = history.map((p, i) => {{
    const x = pad + (i / (history.length - 1)) * (w - 2 * pad);
    const y = h - pad - (((p.pending || 0) + (p.lag || 0)) / maxLag) * (h - 2 * pad);
    return `${{x.toFixed(1)}},${{y.toFixed(1)}}`;
  }}).join(" ");
  return `
    <div class="sub" style="margin-bottom:4px;">
      Recent Samples (${{history.length}}):
      <span style="color:var(--accent)">&#9644; Throughput (peak ${{maxTp.toFixed(0)}} msg/s)</span> &nbsp;|&nbsp;
      <span style="color:var(--warn)">&#9644; Pending+Lag (peak ${{maxLag}})</span>
    </div>
    <svg viewBox="0 0 ${{w}} ${{h}}" style="width:100%;height:64px;background:#0b1120;border:1px solid var(--border);border-radius:8px;">
      <polyline fill="none" stroke="var(--accent)" stroke-width="2" points="${{ptsTp}}" />
      <polyline fill="none" stroke="var(--warn)" stroke-width="1.5" stroke-dasharray="4 3" points="${{ptsLag}}" />
    </svg>`;
}}

function renderAll() {{
  const m = STATE.model || {{}};
  const sc = STATE.scored || {{}};
  const dlq = STATE.dlq || {{}};
  const rd = STATE.redis || {{}};
  const sys = STATE.system || {{}};
  const job = STATE.job || {{}};
  const cv = (m.cv_group_5fold && m.cv_group_5fold.mean) || {{}};

  document.getElementById("metaLine").textContent =
    `Model: ${{m.model_version || "n/a"}} (${{m.model_type || ""}}) | Features: ${{(m.feature_columns || []).length}} | Updated: ${{STATE.generated_at || ""}}`;

  const rb = document.getElementById("redisBadge");
  if (rd.connected) {{
    rb.className = "badge ok";
    rb.textContent = `Redis OK (${{rd.host}}) | raw=${{rd.raw_stream_len}} dlq=${{rd.dlq_stream_len}}`;
  }} else {{
    rb.className = "badge err";
    rb.textContent = `Redis offline (${{rd.host || ""}})`;
  }}

  const totalProcessed = (sc.total || 0) + (dlq.total || 0);
  document.getElementById("kpiGrid").innerHTML = `
    <div class="card">
      <div class="kpi-label">Valid Scored Sessions</div>
      <div class="kpi-val">${{(sc.total || 0).toLocaleString()}}</div>
      <div class="kpi-note">Total processed: ${{totalProcessed.toLocaleString()}}</div>
    </div>
    <div class="card">
      <div class="kpi-label">Flagged High-Risk (&ge; 0.5)</div>
      <div class="kpi-val" style="color:var(--danger)">${{(sc.flagged_count || 0).toLocaleString()}}</div>
      <div class="kpi-note">${{((sc.flagged_rate || 0) * 100).toFixed(2)}}% of valid sessions</div>
    </div>
    <div class="card">
      <div class="kpi-label">DLQ Quarantined</div>
      <div class="kpi-val" style="color:var(--warn)">${{(dlq.total || 0).toLocaleString()}}</div>
      <div class="kpi-note">${{Object.entries(dlq.by_category || {{}}).map(([k,v]) => `${{k}}:${{v}}`).join(", ") || "None"}}</div>
    </div>
    <div class="card">
      <div class="kpi-label">5-Fold Group-CV PR-AUC</div>
      <div class="kpi-val" style="color:var(--ok)">${{cv.pr_auc ? cv.pr_auc.toFixed(4) : "n/a"}}</div>
      <div class="kpi-note">ROC-AUC: ${{cv.roc_auc ? cv.roc_auc.toFixed(4) : "n/a"}} | Brier: ${{cv.brier ? cv.brier.toFixed(4) : "n/a"}}</div>
    </div>
  `;

  const liveProg = job.running ? (job.progress || {{}}) : (job.last_result || {{}});
  const hostMemTxt = sys.host_mem_used_mb != null
    ? `${{sys.host_mem_used_mb}} / ${{sys.host_mem_total_mb}} MB (${{sys.host_mem_pct}}%)`
    : "n/a (non-Linux)";
  document.getElementById("sysGrid").innerHTML = `
    <div class="sys-box">
      <div class="kpi-label">Worker RSS / CPU</div>
      <div class="sys-val">${{fmtNum(sys.process_rss_mb, " MB")}}</div>
      <div class="sub">CPU time: ${{fmtNum(sys.process_cpu_s, "s")}} | cores=${{fmtNum(sys.cpu_count)}}</div>
    </div>
    <div class="sys-box">
      <div class="kpi-label">Container / Host Load</div>
      <div class="sys-val">${{fmtNum(sys.cpu_load_1m)}} <span class="sub">(1m load)</span></div>
      <div class="sub">RAM: ${{hostMemTxt}}</div>
    </div>
    <div class="sys-box">
      <div class="kpi-label">Redis Broker Load</div>
      <div class="sys-val">${{fmtNum(rd.used_memory_mb, " MB")}}</div>
      <div class="sub">Ops/sec: ${{fmtNum(rd.ops_per_sec)}} | clients=${{fmtNum(rd.connected_clients)}}</div>
    </div>
    <div class="sys-box">
      <div class="kpi-label">Queue Depth &amp; Lag</div>
      <div class="sys-val">${{fmtNum(rd.raw_stream_len)}} <span class="sub">msgs</span></div>
      <div class="sub">Pending: ${{fmtNum(rd.pending)}} | Lag: ${{fmtNum(rd.lag)}}</div>
    </div>
    <div class="sys-box">
      <div class="kpi-label">Pipeline Throughput</div>
      <div class="sys-val">${{fmtNum(liveProg.throughput_msg_s, " msg/s")}}</div>
      <div class="sub">Avg latency: ${{fmtNum(liveProg.avg_msg_ms, " ms/msg")}}</div>
    </div>
  `;
  document.getElementById("sparkWrap").innerHTML = renderSparkline(job.history || []);

  const hist = sc.histogram || [];
  const maxBin = Math.max(1, ...hist.map(b => b.count));
  document.getElementById("histChart").innerHTML = hist.length
    ? hist.map((b, i) => `
      <div class="bar-row">
        <span class="bar-label" style="width:72px">${{esc(b.label)}}</span>
        <div class="bar-track"><div class="bar-fill" style="width:${{(b.count / maxBin * 100).toFixed(1)}}%;background:${{i >= 5 ? 'var(--danger)' : 'var(--accent)'}}"></div></div>
        <span class="bar-num">${{b.count}}</span>
      </div>`).join("")
    : `<div class="sub">No scored output yet. Click <strong>Run Stream Replay</strong> above to start.</div>`;

  const accts = sc.top_accounts || [];
  document.getElementById("acctChart").innerHTML = accts.length
    ? accts.map(a => `
      <div class="bar-row">
        <span class="bar-label">${{esc(a.account_id)}} (${{a.sessions}})</span>
        <div class="bar-track"><div class="bar-fill" style="width:${{(a.mean_score * 100).toFixed(1)}}%;background:${{a.mean_score >= 0.5 ? 'var(--danger)' : 'var(--warn)'}}"></div></div>
        <span class="bar-num">${{a.mean_score.toFixed(3)}}</span>
      </div>`).join("")
    : `<div class="sub">No account summary available yet.</div>`;

  renderTables();
}}

function renderTables() {{
  const q = (document.getElementById("searchBox").value || "").trim().toLowerCase();
  const root = document.getElementById("tabContent");

  if (ACTIVE_TAB === "sessions") {{
    const rows = ((STATE.scored && STATE.scored.top_sessions) || []).filter(r =>
      !q || r.session_id.toLowerCase().includes(q)
        || r.account_id.toLowerCase().includes(q)
        || String(r.top_reasons || "").toLowerCase().includes(q)
    );
    if (!rows.length) {{
      root.innerHTML = `<div class="sub">No matching scored sessions.</div>`;
      return;
    }}
    root.innerHTML = `
      <table>
        <thead><tr><th>session_id</th><th>account_id</th><th>event_ts</th><th>risk_score</th><th>top_reasons</th><th>status</th></tr></thead>
        <tbody>
          ${{rows.map(r => `
            <tr>
              <td><code>${{esc(r.session_id)}}</code></td>
              <td><code>${{esc(r.account_id)}}</code></td>
              <td>${{esc(r.event_ts)}}</td>
              <td><strong>${{Number(r.risk_score).toFixed(6)}}</strong></td>
              <td><code>${{esc(r.top_reasons || "-")}}</code></td>
              <td><span class="pill ${{r.risk_score >= 0.5 ? 'pill-high' : 'pill-low'}}">${{r.risk_score >= 0.5 ? 'HIGH RISK' : 'NORMAL'}}</span></td>
            </tr>`).join("")}}
        </tbody>
      </table>`;
    return;
  }}

  if (ACTIVE_TAB === "dlq") {{
    const dlq = STATE.dlq || {{}};
    const cats = dlq.by_category || {{}};
    const fieldsByCat = dlq.fields_by_category || {{}};
    const allEntries = dlq.entries || [];
    if (DLQ_CAT_FILTER !== "ALL" && !cats[DLQ_CAT_FILTER]) {{
      DLQ_CAT_FILTER = "ALL";
    }}

    const pillsHtml = `
      <div class="group-pills">
        <button class="group-pill ${{DLQ_CAT_FILTER === 'ALL' ? 'active' : ''}}" onclick="setDlqCategory('ALL')">
          All (${{allEntries.length}})
        </button>
        ${{Object.entries(cats).map(([cat, count]) => {{
          const fieldText = Object.entries(fieldsByCat[cat] || {{}}).map(([f, n]) => `${{f}}:${{n}}`).join(", ");
          return `<button class="group-pill ${{DLQ_CAT_FILTER === cat ? 'active' : ''}}" onclick="setDlqCategory('${{esc(cat)}}')">
            ${{esc(cat)}} (${{count}}) <span class="sub">[${{esc(fieldText)}}]</span>
          </button>`;
        }}).join("")}}
      </div>`;

    const entries = allEntries.filter(e => {{
      const catOk = DLQ_CAT_FILTER === "ALL" || e.error_category === DLQ_CAT_FILTER;
      const qOk = !q || String(e.session_id || "").toLowerCase().includes(q)
        || String(e.error_category || "").toLowerCase().includes(q)
        || String(e.field || "").toLowerCase().includes(q);
      return catOk && qOk;
    }});

    if (!entries.length) {{
      root.innerHTML = pillsHtml + `<div class="sub">No quarantined DLQ records matching filter.</div>`;
      return;
    }}
    root.innerHTML = pillsHtml + `
      <table class="dlq-table">
        <thead><tr><th>session_id</th><th>error_category</th><th>field</th><th>error_detail &amp; raw payload</th></tr></thead>
        <tbody>
          ${{entries.map(e => `
            <tr>
              <td><code>${{esc(e.session_id)}}</code></td>
              <td><span class="pill pill-warn">${{esc(e.error_category)}}</span></td>
              <td><span class="pill pill-field">${{esc(e.field)}}</span></td>
              <td>
                <div>${{esc(e.error_detail)}}</div>
                <details data-sid="${{esc(e.session_id)}}" ${{OPEN_DLQ_RECORDS.has(String(e.session_id)) ? "open" : ""}} ontoggle="toggleDlqRecord(this)">
                  <summary style="cursor:pointer;color:var(--muted);font-size:12px;">Inspect raw record</summary>
                  <pre>${{formatRawRecordHtml(e.raw_record, e.field)}}</pre>
                </details>
              </td>
            </tr>`).join("")}}
        </tbody>
      </table>`;
    return;
  }}

  const m = STATE.model || {{}};
  const folds = (m.cv_group_5fold && m.cv_group_5fold.per_fold) || [];
  const ug = (m.cv_ungrouped_5fold_contrast && m.cv_ungrouped_5fold_contrast.mean) || {{}};
  const posCoefs = (m.top_coefficients && m.top_coefficients.positive) || [];
  const negCoefs = (m.top_coefficients && m.top_coefficients.negative) || [];

  root.innerHTML = `
    <div class="grid-2">
      <div>
        <h2>5-Fold StratifiedGroupKFold (by account_id)</h2>
        <table>
          <thead><tr><th>Fold</th><th>Accounts</th><th>Pos</th><th>PR-AUC</th><th>ROC-AUC</th><th>Brier</th></tr></thead>
          <tbody>
            ${{folds.map(f => `
              <tr>
                <td>${{f.fold}}</td><td>${{f.n_accounts}}</td><td>${{f.n_pos}}</td>
                <td>${{f.pr_auc.toFixed(4)}}</td><td>${{f.roc_auc.toFixed(4)}}</td><td>${{f.brier.toFixed(4)}}</td>
              </tr>`).join("")}}
          </tbody>
        </table>
        <div class="sub" style="margin-top:8px;">
          Ungrouped CV contrast PR-AUC: ${{ug.pr_auc ? ug.pr_auc.toFixed(4) : "n/a"}} (masks fold variance by 3.5x)
        </div>
      </div>
      <div>
        <h2>Top Standardized Coefficients</h2>
        ${{posCoefs.slice(0, 5).map(c => `
          <div class="bar-row"><span class="bar-label">${{esc(c.feature)}}</span>
            <div class="bar-track"><div class="bar-fill" style="width:${{Math.min(100, Math.abs(c.coef) / 1.7 * 100).toFixed(1)}}%;background:var(--danger)"></div></div>
            <span class="bar-num">+${{c.coef.toFixed(3)}}</span></div>`).join("")}}
        ${{negCoefs.slice(0, 5).map(c => `
          <div class="bar-row"><span class="bar-label">${{esc(c.feature)}}</span>
            <div class="bar-track"><div class="bar-fill" style="width:${{Math.min(100, Math.abs(c.coef) / 1.7 * 100).toFixed(1)}}%;background:var(--ok)"></div></div>
            <span class="bar-num">${{c.coef.toFixed(3)}}</span></div>`).join("")}}
      </div>
    </div>`;
}}

function schedulePoll(ms) {{
  if (POLL_TIMER && POLL_MS === ms) return;
  if (POLL_TIMER) clearInterval(POLL_TIMER);
  POLL_MS = ms;
  POLL_TIMER = setInterval(refreshData, ms);
}}

async function refreshData() {{
  try {{
    const res = await fetch("/api/data");
    const data = await res.json();
    STATE = data;
    renderAll();

    const banner = document.getElementById("statusBanner");
    const btn = document.getElementById("replayBtn");
    if (data.job && data.job.running) {{
      banner.style.display = "block";
      const p = data.job.progress || {{}};
      banner.textContent = `Running (${{data.job.phase || "working"}}): scored=${{p.scored || 0}}, dlq=${{p.dlq || 0}}, throughput=${{p.throughput_msg_s || 0}} msg/s`;
      btn.disabled = true;
      schedulePoll(700);
    }} else {{
      btn.disabled = false;
      schedulePoll(1500);
      if (data.job && data.job.last_error) {{
        banner.style.display = "block";
        banner.textContent = "Replay error: " + data.job.last_error;
      }} else if (data.job && data.job.last_result) {{
        banner.style.display = "block";
        const r = data.job.last_result;
        banner.textContent = `Last replay finished: published=${{r.published}}, scored=${{r.scored}}, dlq=${{r.dlq}} in ${{r.total_s}}s (${{r.throughput_msg_s}} msg/s)`;
      }}
    }}
  }} catch (err) {{
    document.getElementById("telemetryNote").textContent = "Dashboard poll failed: " + err;
  }}
}}

async function triggerReplay() {{
  const btn = document.getElementById("replayBtn");
  const banner = document.getElementById("statusBanner");
  btn.disabled = true;
  banner.style.display = "block";
  banner.textContent = "Starting Redis Stream replay...";
  const res = await fetch("/api/replay", {{ method: "POST" }});
  const body = await res.json();
  if (!res.ok) {{
    banner.textContent = "Error: " + (body.error || res.statusText);
    btn.disabled = false;
    return;
  }}
  schedulePoll(700);
}}

renderAll();
refreshData();
schedulePoll(1500);
</script>
</body>
</html>
"""
