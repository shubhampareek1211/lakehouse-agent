// Lakehouse Agent front end: plain JS, no build step. One trail renderer for live runs (SSE) and stored runs,
// one status map, and one stream client that resumes after a dropped connection. Every region that loads data has
// four states: loading (skeleton), empty (one line and one action), error (what happened, what to do), full.
"use strict";

const $ = (id) => document.getElementById(id);
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const num = (n) => (n == null || n === "" || isNaN(Number(n)) ? "" : Number(n).toLocaleString("en-US"));
const cut = (s, n) => { s = String(s ?? ""); return s.length > n ? s.slice(0, n - 1) + "…" : s; };
const hhmmss = (ts) => (String(ts ?? "").match(/(\d{2}:\d{2}:\d{2})/) || [, ""])[1];
const day = (ts) => String(ts ?? "").slice(0, 16).replace("T", " ");
const fill = (t) => `<span class="fill">${esc(t)}</span>`;
const reducedMotion = () => window.matchMedia("(prefers-reduced-motion: reduce)").matches;

// --------------------------------------------------------------------------------------------- statuses
// One map for every status a run can have (agent/context.py TRANSITIONS). Amber = waiting on a person; blue = the
// agent is working; ok / bad / warn = outcomes; the rest neutral.
const STATUS = {
  created: ["Created", ""], awaiting_spec_confirmation: ["Awaiting your spec confirmation", "person"],
  spec_confirmed: ["Spec confirmed", ""], building: ["Building", "cool"], awaiting_approval: ["Awaiting your approval", "person"],
  escalated: ["Escalated to you", "person"], failed: ["Failed", "bad"], promoting: ["Promoting", "cool"],
  promoted: ["Promoted", "ok"], promote_failed: ["Promotion failed", "bad"], rolled_back: ["Rolled back", ""],
  rejected: ["Rejected", ""], answered: ["Answered", "ok"], answered_unverified: ["Answered, not verified", "warn"],
  investigating: ["Investigating", "cool"], resolved: ["Resolved", "ok"], discarded: ["Discarded", ""],
};
const statusLabel = (s) => (STATUS[s] || [String(s ?? "").replace(/_/g, " ")])[0];
const statusChip = (s) => `<span class="chip ${(STATUS[s] || [])[1] || ""}">${esc(statusLabel(s))}</span>`;
const MODE_LABEL = { build: "Build", explore: "Question", ops: "Ops drill" };
const WAITING = new Set(["awaiting_approval", "escalated"]);  // waiting on a person's decision

function announce(text) {  // the one aria-live region: milestones only (stage, done, error)
  const a = $("announce");
  if (!a || !text) return;
  a.textContent = "";
  setTimeout(() => { a.textContent = text; }, 40);
}

const skeleton = (lines = 3, label = "Loading") =>
  `<div class="pad stack-s" aria-busy="true">${"<span class=\"skel\"></span>".repeat(lines)}<span class="sr">${esc(label)}</span></div>`;
const errorBox = (title, text, retryLabel = "Try again") =>
  `<div class="pad stack-s" role="alert"><span class="chip bad">${esc(title)}</span><p>${esc(text)}</p>` +
  `<button type="button" class="btn" data-retry>${esc(retryLabel)}</button></div>`;

function usageBits(u, seconds) {
  return {
    tokens: u && u.total_tokens ? num(u.total_tokens) : null,
    cost: u && u.dollars != null ? "$" + Number(u.dollars).toFixed(2) : null,
    elapsed: seconds != null ? `${Math.round(seconds)} s` : null,
  };
}
const costCell = (u) => (u && u.dollars != null ? `<span class="measured">$${Number(u.dollars).toFixed(2)}</span>`
  : fill(u && u.total_tokens ? "shows once prices.yaml has prices" : "from the run record"));

// --------------------------------------------------------------------------------------------- HTTP
class HttpError extends Error { constructor(status, msg) { super(msg); this.status = status; } }
// A 503 carries the server's own explanation (e.g. Databricks is unavailable): show it instead of a generic line.
const whyFailed = (e, fallback) => (e && e.status === 503 && e.message ? e.message : fallback);

async function getJSON(path) {
  const r = await fetch(path, { headers: { Accept: "application/json" } });
  const data = await r.json().catch(() => ({}));
  if (!r.ok) throw new HttpError(r.status, data.detail || r.statusText);
  return data;
}

async function postJSON(path, body) {
  const r = await fetch(path, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) });
  const data = await r.json().catch(() => ({}));
  if (!r.ok) throw new HttpError(r.status, typeof data.detail === "string" ? data.detail : r.statusText);
  return data;
}

function busy(btn, on, label) {
  if (!btn) return;
  if (!btn.dataset.label) btn.dataset.label = btn.textContent;
  btn.disabled = on;
  if (on) btn.setAttribute("aria-busy", "true"); else btn.removeAttribute("aria-busy");
  btn.textContent = on && label ? label : btn.dataset.label;
}

// The dataset this browser works on (header picker and the Data page). The server keeps it in a cookie and every
// page's samples, runs and ops drills follow it; switching reloads the page.
async function useDataset(id) {
  await postJSON("/api/dataset", { id });
  location.reload();
}

function initDatasetPicker() {
  const sel = $("datasetPick");
  if (!sel) return;
  sel.addEventListener("change", async () => {
    sel.disabled = true;
    try { await useDataset(sel.value); }
    catch (e) { sel.value = sel.dataset.current; sel.disabled = false; announce(`Couldn’t switch: ${e.message}`); }
  });
}

function initDatasets() {
  document.querySelectorAll("[data-use]").forEach((b) => b.addEventListener("click", async () => {
    busy(b, true, "Switching…");
    try { await useDataset(b.dataset.use); }
    catch (e) { busy(b, false); announce(`Couldn’t switch: ${e.message}`); }
  }));
}

function initTry() {  // "Try" buttons fill the field above them
  document.querySelectorAll("[data-try]").forEach((b) => {
    b.addEventListener("click", () => { const t = $(b.dataset.try); t.value = b.dataset.text; t.focus(); });
  });
}

// --------------------------------------------------------------------------------------------- trail
// Each event becomes one row: time, who, what, detail. Agent rows (tool calls, artifacts, checks, critic, stages)
// are blue; a person's rows (spec confirmed, approve, reject, rollback) are amber (.signed). A new builder round
// starts a "Round N of 3" row (.round); failed checks and critic revisions are .warned; errors and a dropped stream
// are .broke.
const STAGE_WHO = { spec: "Spec reader", facts: "Code", memory: "Session", builder: "Builder", checker: "Checker", critic: "Critic", pipeline: "Dev pipeline",
  investigator: "Investigator", explorer: "Explorer", promote: "Promoter" };
const AGENT_WHO = { SpecExtractor: "Spec reader", Builder: "Builder", OpsInvestigator: "Investigator", Explorer: "Explorer" };
const TOOL_TEXT = { search_tables: "Searched the catalog", describe_table: "Read the table's columns", profile_table: "Profiled columns",
  sample_rows: "Sampled rows", run_sql_readonly: "Ran a read-only query", run_sql_sandbox: "Ran SQL in the sandbox",
  explain_sql: "Checked that the SQL compiles", get_lineage: "Read lineage", get_pipeline_status: "Read the pipeline status",
  read_event_log: "Read the pipeline event log", get_expectation_results: "Read expectation results",
  search_past_findings: "Searched past incidents", read_pipeline_file: "Read a pipeline file", list_pipelines: "Listed pipelines" };
const TIER_WHERE = { fast: "on the SQL warehouse", slow: "on the dev pipeline", ops: "in the ops checks" };
const MAX_ROUNDS = 3;

function argsText(a) {
  let s = typeof a === "string" ? a : JSON.stringify(a ?? "");
  try { const o = JSON.parse(s); s = Object.values(o).map((v) => (typeof v === "string" ? v : JSON.stringify(v))).join(" · "); } catch (e) { /* keep raw */ }
  return cut(s.replace(/\s+/g, " "), 220);
}

function diffHtml(diff) {
  return String(diff ?? "").split("\n").map((l) => {
    const cls = l.startsWith("@@") ? "hunk" : l.startsWith("+") && !l.startsWith("+++") ? "plus" : l.startsWith("-") && !l.startsWith("---") ? "minus" : "";
    return `<span class="${cls}">${esc(l) || " "}</span>`;
  }).join("");
}

function checksList(checks) {
  return `<ul class="checklist">${checks.map((c) => `<li class="${c.passed ? "" : "bad"}"><span class="measured cool">${esc(c.name)}</span> ` +
    `<span class="${c.passed ? "ok" : "bad"}">${c.passed ? "passed" : "failed"}</span> <span class="muted">${esc(cut(c.details, 300))}</span></li>`).join("")}</ul>`;
}

class Trail {
  constructor(ol, opts = {}) {
    this.ol = ol; this.opts = opts; this.round = 1; this.count = 0; this.checks = {}; this.lastEvent = null;
  }

  clear() { this.ol.innerHTML = ""; this.round = 1; this.count = 0; this.checks = {}; }

  row({ kind = "", when = "", who = "", whoClass = "cool", text = "", detail = "", extra = "", html = false }) {
    const li = document.createElement("li");
    li.className = kind;
    li.innerHTML = `<span class="when measured cool" title="${esc(when)} UTC">${esc(hhmmss(when))}</span><div class="what">` +
      (who ? `<span class="who ${whoClass}">${esc(who)}</span>` : "") +
      (text ? `<span class="text">${html ? text : esc(text)}</span>` : "") +
      (detail ? `<span class="detail measured">${esc(detail)}</span>` : "") + extra + "</div>";
    this.ol.appendChild(li);
    this.count++;
    if (this.opts.follow) li.scrollIntoView({ block: "nearest" });
    return li;
  }

  newRound(n, when) {
    if (n > this.round) {
      this.round = n;
      this.row({ kind: "round", when, text: `Round ${n} of ${MAX_ROUNDS}`, whoClass: "" });
      this.opts.onRound && this.opts.onRound(n);
    }
  }

  // Person rows from the status record: confirming the spec, approving, rejecting, rolling back.
  person(status, ts, decision) {
    const by = decision && decision.approver ? ` (${decision.approver})` : "";
    const text = { spec_confirmed: "Confirmed the spec", promoting: `Approved the promotion${by}`, rejected: `Rejected${by}`,
      rolled_back: "Rolled the promotion back", resolved: `Approved the dev fix${by}` }[status];
    if (text) this.row({ kind: "signed", when: ts, who: "You", whoClass: "person", text });
  }

  add(ev) {
    if (!ev || ev.type === "tool_result" || ev.type === "end" || ev.type === "stream") return null;
    this.lastEvent = ev;
    const when = ev.ts;
    const m = ev.type === "stage" && /round (\d+)/i.exec(ev.text || "");
    const r = Math.max(ev.round || 0, m ? Number(m[1]) : 0);
    if (r) this.newRound(r, when);
    switch (ev.type) {
      case "stage":
        return this.row({ when, who: STAGE_WHO[ev.stage] || "Agent", text: ev.text });
      case "tool_call":
        return this.row({ when, who: ev.tool, whoClass: "cool measured", text: TOOL_TEXT[ev.tool] || "Called a tool", detail: argsText(ev.args) });
      case "repair":
        return this.row({ kind: "warned", when, who: AGENT_WHO[ev.agent] || "Agent", text: "The reply was not valid JSON, so it was asked once to repair it", detail: cut(ev.error, 200) });
      case "spec": {
        const probs = ev.problems || [];
        return this.row({ kind: probs.length ? "warned" : "", when, who: "Spec reader",
          text: probs.length ? `Spec extracted, with ${probs.length} problem${probs.length > 1 ? "s" : ""} to look at` : "Spec extracted",
          detail: probs.join("; ") });
      }
      case "artifacts": {
        const a = ev.artifacts || {};
        const cols = Object.keys(a.column_comments || {}).length, exps = (a.expectations || []).length;
        return this.row({ when, who: "Builder", text: `Wrote ${a.output_name}: ${cols} column${cols === 1 ? "" : "s"} and ${exps} expectation${exps === 1 ? "" : "s"}`,
          extra: `<details><summary>The SQL</summary><pre class="code" tabindex="0">${esc(`WITH src AS (\n${a.source_cte}\n)\n${a.select_sql}`)}</pre></details>` +
            (a.notes ? `<span class="detail">${esc(cut(a.notes, 300))}</span>` : "") });
      }
      case "checks": {
        const cs = ev.checks || [], failed = cs.filter((c) => !c.passed);
        this.checks[ev.tier || "fast"] = cs;
        this.opts.onChecks && this.opts.onChecks(ev);
        return this.row({ kind: failed.length ? "warned" : "", when, who: "Checker",
          text: `${cs.length - failed.length} of ${cs.length} passed ${TIER_WHERE[ev.tier] || ""}`.trim(),
          detail: failed.map((c) => `${c.name}: ${cut(c.details, 160)}`).join(" | "),
          extra: `<details><summary>Every check</summary>${checksList(cs)}</details>` });
      }
      case "critic": {
        const ok = ev.verdict === "approve", issues = ev.issues || [];
        const notes = issues.map((i) => `<li><span class="${i.severity === "high" ? "bad" : i.severity === "medium" ? "warn" : "muted"}">${esc(i.severity)}</span> ` +
          `${esc(i.location)}: ${esc(i.issue)}${i.suggested_fix ? ` <span class="muted">Suggests: ${esc(i.suggested_fix)}</span>` : ""}</li>`).join("");
        return this.row({ kind: ok ? "" : "warned", when, who: "Critic",
          text: `${ok ? "Approved" : "Asked for changes"}${issues.length ? `, with ${issues.length} note${issues.length > 1 ? "s" : ""}` : ""}`,
          detail: cut(ev.summary, 400), extra: notes ? `<details><summary>The notes</summary><ul class="notes">${notes}</ul></details>` : "" });
      }
      case "diagnosis": {
        const d = ev.diagnosis || {};
        return this.row({ when, who: "Investigator", text: `Diagnosis: ${d.category}${d.affected_column ? ` on ${d.affected_column}` : ""}`,
          detail: cut(d.evidence, 300),
          extra: ev.diff ? `<details><summary>The patch to dev silver/trips.sql</summary><pre class="code diff" tabindex="0">${diffHtml(ev.diff)}</pre></details>` : "" });
      }
      case "run":
        return this.row({ when, who: "Agent", text: "Run started", detail: ev.run_id });
      case "warn":
        return this.row({ kind: "warned", when, who: "Agent", text: ev.text });
      case "error":
        return this.row({ kind: "broke", when, who: "System", text: ev.message || "The run failed" });
      case "done": {
        const s = ev.summary || {}, u = usageBits(s.usage, s.seconds);
        const bits = [`${s.rounds ?? 1} round${s.rounds === 1 ? "" : "s"}`, u.tokens && `${u.tokens} tokens`, u.cost, u.elapsed].filter(Boolean).join(", ");
        const cta = WAITING.has(ev.status) && this.opts.ctaHref
          ? `<a class="btn primary sign" href="${esc(this.opts.ctaHref)}">${ev.status === "awaiting_approval" ? "Review and approve" : "Open the run"}</a>` : "";
        return this.row({ kind: ["failed", "promote_failed"].includes(ev.status) ? "broke" : ev.status === "escalated" ? "warned" : "",
          when, who: "Agent", text: `${statusLabel(ev.status)}${ev.reason ? `: ${ev.reason}` : ""}`, detail: bits, extra: cta });
      }
      default:
        return null;
    }
  }
}

// --------------------------------------------------------------------------------------------- streams
// Start or watch a run's live stream. Each event carries `i`; if the connection drops, the run keeps going on the
// server and reconnect() resumes after the last event shown (/api/streams/<sid>?after=N).
function openStream(url, h) {
  let sid = null, last = 0, ended = false, es = null;
  const connect = (u) => {
    es = new EventSource(u);
    es.onmessage = (m) => {
      const ev = JSON.parse(m.data);
      if (ev.type === "stream") { sid = ev.sid; h.onStream && h.onStream(ev); return; }
      if (ev.i) last = Math.max(last, ev.i);
      if (ev.type === "end") { ended = true; es.close(); h.onEnd && h.onEnd(); return; }
      h.onEvent(ev);
    };
    es.onerror = () => {
      if (ended) return;
      es.close();
      h.onDrop && h.onDrop(sid ? reconnect : null);
    };
  };
  const reconnect = () => connect(`/api/streams/${encodeURIComponent(sid)}?after=${last}`);
  connect(url);
  return { close() { ended = true; es && es.close(); }, get sid() { return sid; } };
}

// A dropped-stream row with a Reconnect button (or a pointer to History if the stream can't be resumed).
function dropRow(trail, reconnect) {
  const li = trail.row({ kind: "broke", when: new Date().toISOString(), who: "System",
    text: reconnect ? "Lost the live stream. The run keeps going on the server." : "Lost the live stream before the run started.",
    extra: reconnect ? `<button type="button" class="btn" data-reconnect>Reconnect</button>` : `<a class="btn" href="/history">Open History</a>` });
  announce("Lost the live stream");
  const b = li.querySelector("[data-reconnect]");
  if (b) b.addEventListener("click", () => { b.disabled = true; li.querySelector(".text").textContent = "Reconnecting after the last event shown…"; reconnect(); });
}

const milestone = (ev) => {
  if (ev.type === "stage") announce(ev.text);
  else if (ev.type === "done") announce(`Run finished: ${statusLabel(ev.status)}`);
  else if (ev.type === "error") announce(`Error: ${ev.message || ""}`);
};

// --------------------------------------------------------------------------------------------- spec form
function constraintText(c) {
  switch (c.kind) {
    case "rows_excluded": return [`Exclude rows where ${c.predicate}`, "constraint_rows_excluded"];
    case "rows_kept": return [`Keep rows where ${c.predicate}`, "constraint_rows_kept"];
    case "nulls_kept": return [`Keep rows where ${c.column} is NULL`, "constraint_nulls_kept"];
    case "columns_present": return [`Has the columns ${c.columns.join(", ")}`, "schema_matches_spec"];
    case "grain_unique": return [`One row per ${c.columns.join(" and ")}`, "grain_is_unique"];
    case "time_range": return [`${c.column} from ${c.start} to ${c.end}`, "constraint_time_range"];
    case "value_range": return [`${c.column} between ${c.min ?? "any"} and ${c.max ?? "any"}`, "constraint_value_range"];
    case "naming": return [`Column names are ${c.convention}`, "constraint_naming"];
    default: return [JSON.stringify(c), "constraint"];
  }
}

// The spec as one plain card: what the table is, what each column means (the analyst's definitions, once), and the
// rules code checks. `results` (check name -> passed) adds a Result column on the run page; `editable` makes the
// table name an input on the Build page.
function specFormHtml(spec, results, editable) {
  const defs = spec.definitions || {}, cols = spec.required_columns || [];
  const colRows = cols.map((c) => `<tr><td class="measured">${esc(c)}</td><td>${defs[c] ? esc(defs[c]) : "<span class=\"muted\">As named</span>"}</td></tr>`)
    .concat(Object.keys(defs).filter((k) => !cols.includes(k)).map((k) => `<tr><td>${esc(k)}</td><td>${esc(defs[k])}</td></tr>`)).join("");
  const resultCell = (check) => (results[check] === undefined ? "<span class=\"chip\">Not run</span>"
    : results[check] ? "<span class=\"chip ok\">Passed</span>" : "<span class=\"chip bad\">Failed</span>");
  const rules = (spec.constraints || []).map((c) => {
    const [text, check] = constraintText(c);
    return `<tr><td>${esc(text)}</td><td class="measured cool">${esc(check)}</td>${results ? `<td>${resultCell(check)}</td>` : ""}</tr>`;
  }).join("");
  const name = editable
    ? `<span class="row name-row"><span class="measured">gold.</span><input id="outName" class="input measured" value="${esc(spec.output_name)}" aria-label="Table name" spellcheck="false"></span>`
    : `<span class="measured cool">gold.${esc(spec.output_name)}</span>`;
  const unver = (spec.unverifiable || []).length
    ? `<div class="pad stack-xs"><h3>No check can prove these</h3><ul class="plain">${spec.unverifiable.map((u) => `<li>${esc(u)}</li>`).join("")}</ul></div>` : "";
  return `<div class="pad"><dl class="facts">
      <dt>Table</dt><dd>${name}</dd>
      <dt>Reads</dt><dd class="measured">${esc((spec.source_tables || []).join(", ")) || "<span class=\"muted\">The builder picks it</span>"}</dd>
      <dt>One row per</dt><dd>${esc((spec.grain || []).join(" and "))}</dd>
      <dt>Goal</dt><dd>${esc(spec.goal)}</dd></dl></div>
    <table class="tbl"><thead><tr><th scope="col">Column</th><th scope="col">What it means</th></tr></thead><tbody>${colRows}</tbody></table>
    ${rules ? `<table class="tbl"><thead><tr><th scope="col">Rule the checker enforces</th><th scope="col">Check</th>${results ? "<th scope=\"col\">Result</th>" : ""}</tr></thead><tbody>${rules}</tbody></table>` : ""}
    ${unver}`;
}

// --------------------------------------------------------------------------------------------- Build
function initBuild() {
  initTry();
  let runId = null, spec = null, extractedFrom = null;
  const trail = new Trail($("trail"), { follow: false, onRound: (n) => { $("mRound").textContent = n; },
    onChecks: () => {
      const all = Object.values(trail.checks).flat();
      $("mChecks").textContent = all.filter((c) => c.passed).length;
      $("mChecksOf").textContent = `of ${all.length}`;
    } });
  const step = (n) => document.querySelectorAll("#steps li").forEach((li) => {
    if (Number(li.dataset.step) === n) li.setAttribute("aria-current", "step"); else li.removeAttribute("aria-current");
  });
  const setStatus = (s) => { $("runStatus").innerHTML = statusChip(s); const c = $("liveChip"); c.className = `chip ${(STATUS[s] || [])[1] || ""}`; c.textContent = statusLabel(s); };
  const help = (id, msg, bad) => {
    const h = $(id);
    if (!h.dataset.base) h.dataset.base = h.textContent;
    h.textContent = msg || h.dataset.base;
    h.classList.toggle("bad", Boolean(bad));
    if (bad) h.setAttribute("role", "alert"); else h.removeAttribute("role");
  };

  // The card and the JSON are two views of one spec; the JSON wins while it is open.
  const syncFromJson = () => {
    if ($("specJsonWrap").classList.contains("hidden")) return true;
    try { spec = JSON.parse($("specJson").value); return true; } catch (e) { help("confirmHelp", `The JSON doesn't parse: ${e.message}`, true); return false; }
  };
  const showSpec = () => {
    $("specPanel").classList.remove("hidden");
    $("specBtn").classList.remove("primary");  // one primary per screen: Confirm and build takes over
    $("specForm").innerHTML = specFormHtml(spec, null, true);
    $("specJson").value = JSON.stringify(spec, null, 2);
    $("outName").addEventListener("input", (e) => { spec.output_name = e.target.value.trim(); $("specJson").value = JSON.stringify(spec, null, 2); help("confirmHelp"); });
  };
  $("jsonToggle").addEventListener("click", () => {
    const open = $("specJsonWrap").classList.contains("hidden");
    if (!open && !syncFromJson()) return;
    if (!open) showSpec();
    $("specJsonWrap").classList.toggle("hidden", !open);
    $("specForm").classList.toggle("hidden", open);
    $("jsonToggle").textContent = open ? "Back to the summary" : "Edit as JSON";
    $("jsonToggle").setAttribute("aria-expanded", String(open));
  });

  // A spec belongs to the request it was read from: change the request and the spec goes stale.
  const markStale = () => {
    if (!spec || $("buildBtn").dataset.started) return;
    const stale = $("req").value.trim() !== extractedFrom;
    $("staleNote").classList.toggle("hidden", !stale);
    $("specForm").classList.toggle("stale", stale);
    $("buildBtn").disabled = stale;
  };
  $("req").addEventListener("input", markStale);
  document.querySelectorAll("[data-try]").forEach((b) => b.addEventListener("click", markStale));

  const extract = async () => {
    help("specHelp");
    busy($("specBtn"), true, "Reading your request, about 30 s…");
    $("problems").innerHTML = "";
    const previous = runId;
    try {
      const d = await postJSON("/api/spec", { request: $("req").value });
      if (previous) postJSON(`/api/runs/${previous}/discard`, {}).catch(() => {});  // the old draft is replaced
      runId = d.run_id; spec = d.spec; extractedFrom = $("req").value.trim();
      $("specJsonWrap").classList.add("hidden"); $("specForm").classList.remove("hidden"); $("jsonToggle").textContent = "Edit as JSON";
      showSpec(); markStale(); step(2);
      const notes = [d.name_note, d.problems.length ? `Look at these before you confirm: ${d.problems.join("; ")}` : ""].filter(Boolean);
      $("problems").innerHTML = notes.map((n) => `<p class="note warn" role="status">${esc(n)}</p>`).join("");
      setStatus("awaiting_spec_confirmation");
      help("confirmHelp");
      announce("Spec ready to read");
      $("spec-h").scrollIntoView({ block: "start" });
    } catch (e) {
      help("specHelp", e.message, true);
    }
    busy($("specBtn"), false);
  };
  $("specBtn").addEventListener("click", extract);
  $("reextract").addEventListener("click", extract);

  const follow = (url, rid, startedAt) => {
    $("buildPanel").classList.remove("hidden");
    $("runLink").textContent = rid; $("runLink").href = `/runs/${rid}`;
    trail.opts.ctaHref = `/runs/${rid}`;
    setStatus("building"); step(3);
    busy($("specBtn"), true); $("specBtn").classList.remove("primary");  // one run per page
    const started = startedAt || Date.now();
    const tick = setInterval(() => { $("mElapsed").innerHTML = `<span class="reading-s">${Math.round((Date.now() - started) / 1000)} s</span>`; }, 1000);
    $("buildPanel").scrollIntoView({ block: "start" });
    openStream(url, {
      onEvent: (ev) => {
        trail.add(ev); milestone(ev);
        if (ev.type === "done") {
          clearInterval(tick);
          const s = ev.summary || {}, u = usageBits(s.usage, s.seconds);
          setStatus(ev.status);
          if (u.tokens) $("mTokens").innerHTML = `<span class="reading-s">${u.tokens}</span>`;
          if (u.elapsed) $("mElapsed").innerHTML = `<span class="reading-s">${u.elapsed}</span>`;
          $("runCost").innerHTML = costCell(s.usage);
          if (ev.status === "awaiting_approval") step(4);
        }
        if (ev.type === "error") { clearInterval(tick); setStatus("failed"); }
      },
      onEnd: () => clearInterval(tick),
      onDrop: (reconnect) => dropRow(trail, reconnect),
    });
  };

  $("buildBtn").addEventListener("click", async () => {
    if (!syncFromJson()) return;
    help("confirmHelp");
    busy($("buildBtn"), true, "Starting the build…");
    try {
      await postJSON(`/api/runs/${runId}/confirm`, { spec });
      const { ticket } = await postJSON("/api/stream-ticket", { purpose: `build:${runId}` });
      $("buildBtn").dataset.started = "1";
      $("buildBtn").textContent = "Building";
      $("specForm").classList.add("done");
      trail.clear();
      trail.person("spec_confirmed", new Date().toISOString());
      follow(`/api/runs/${runId}/build?ticket=${encodeURIComponent(ticket)}&critic=${$("critic").checked}`, runId);
    } catch (e) {
      const nameProblem = /output_name/.test(e.message);
      help("confirmHelp", nameProblem ? `${e.message.replace(/^output_name: /, "")}. Change the table name above.` : e.message, true);
      busy($("buildBtn"), false);
      if (nameProblem && $("outName")) $("outName").focus();
    }
  });

  // /build?run=<id>: watch a build running in this server. /build?draft=<id>: pick up an unconfirmed spec.
  const q = new URLSearchParams(location.search);
  if (q.get("run")) {
    const id = q.get("run");
    getJSON(`/api/runs/${encodeURIComponent(id)}`).then((d) => {
      if (d.live && !d.live.done) {
        runId = id; $("buildBtn").dataset.started = "1";
        $("req").value = (d.summary || {}).request || ""; $("req").readOnly = true;
        follow(`/api/streams/${encodeURIComponent(d.live.sid)}?after=0`, id, d.live.started * 1000);
      }
      else location.replace(`/runs/${encodeURIComponent(id)}`);
    }).catch(() => {});
  } else if (q.get("draft")) {
    const id = q.get("draft");
    getJSON(`/api/runs/${encodeURIComponent(id)}`).then((d) => {
      const s = d.summary || {};
      if (d.status !== "awaiting_spec_confirmation" || !s.spec) { location.replace(`/runs/${encodeURIComponent(id)}`); return; }
      runId = id; spec = s.spec; $("req").value = s.request || ""; extractedFrom = $("req").value.trim();
      showSpec(); markStale(); step(2); setStatus("awaiting_spec_confirmation");
    }).catch(() => {});
  }
}

// --------------------------------------------------------------------------------------------- Explore
function answerHtml(runId, res, status, steps) {
  const a = res.answer || {}, verified = status === "answered" && res.verified !== false;
  const big = (a.numbers || [])[0];
  return `<section class="panels" aria-labelledby="ans-h">
    <div class="pad stack-s">
      <div class="panel-head"><h2 id="ans-h">Answer</h2><span class="chip ${verified ? "ok" : "warn"}">${verified ? "Verified" : "Not verified"}</span></div>
      ${big != null ? `<span class="reading">${esc(num(big))}</span>` : ""}
      <p class="answer">${esc(a.answer)}</p>
      ${verified ? `<p>Code ran the evidence query again and every number matched.</p>`
        : `<p class="warn">${esc(res.details || "The evidence query gave a different result when code ran it again.")} Treat this as a lead and read the SQL before you quote it.</p>`}
    </div>
    <div class="pad stack-s">
      <details open><summary>Evidence SQL</summary><pre class="code" tabindex="0">${esc(a.evidence_sql)}</pre></details>
      ${a.caveats ? `<p>${esc(a.caveats)}</p>` : ""}
      ${steps ? `<details><summary>How the agent got this</summary><ol class="trail" data-steps>${steps}</ol></details>` : ""}
      <div class="row"><a class="btn" href="/build">Build a table from this</a>${runId ? `<a href="/runs/${esc(runId)}">Open in history</a>` : ""}</div>
    </div></section>`;
}

function initExplore() {
  initTry();
  getJSON("/api/runs?mode=explore&limit=5").then((runs) => {
    $("recent").innerHTML = runs.length ? runs.map((r) =>
      `<div class="stack-xs"><a href="/runs/${esc(r.run_id)}">${esc(cut(r.request, 90))}</a><span class="measured cool">${esc(r.run_id)}</span></div>`).join("")
      : `<p>No questions yet. Ask one on the left; it lands here.</p>`;
  }).catch((e) => { $("recent").innerHTML = `<p class="bad">${esc(whyFailed(e, "Couldn’t load recent questions."))}</p>`; });

  const ask = async () => {
    $("askHelp").classList.remove("bad");
    busy($("askBtn"), true, "Asking…");
    const area = $("answerArea");
    area.innerHTML = `<section class="panel pad stack-s" aria-label="Working"><span class="chip cool">Working</span><ol class="trail" id="liveSteps"></ol><span class="skel"></span><span class="skel"></span></section>`;
    const trail = new Trail($("liveSteps"));
    let runId = null;
    try {
      const { ticket } = await postJSON("/api/stream-ticket", { purpose: "explore" });
      openStream(`/api/explore?q=${encodeURIComponent($("q").value)}&ticket=${encodeURIComponent(ticket)}`, {
        onEvent: (ev) => {
          if (ev.type === "run") runId = ev.run_id;
          milestone(ev);
          if (ev.type === "done") {
            const res = (ev.summary || {}).result || {};
            runId = runId || ev.run_id;
            if (res.answer) { const steps = $("liveSteps").innerHTML; area.innerHTML = answerHtml(runId, res, ev.status, steps); }
            else area.innerHTML = `<section class="panel pad stack-s" role="alert"><span class="chip bad">No answer</span><p>${esc(ev.reason || statusLabel(ev.status))}</p><button type="button" class="btn" data-ask>Ask again</button></section>`;
          } else if (ev.type === "error") {
            area.innerHTML = `<section class="panel pad stack-s" role="alert"><span class="chip bad">No answer</span><p>The run stopped: ${esc(ev.message)}. Nothing was counted.</p>` +
              `<p>The SQL warehouse may be starting up. Ask again in a minute.</p><button type="button" class="btn" data-ask>Ask again</button></section>`;
          } else trail.add(ev);
        },
        onEnd: () => busy($("askBtn"), false),
        onDrop: (reconnect) => { if ($("liveSteps")) dropRow(trail, reconnect); busy($("askBtn"), false); },
      });
    } catch (e) {
      area.innerHTML = `<p class="note bad" role="alert">${esc(e.message)}</p>`;
      busy($("askBtn"), false);
    }
  };
  $("askBtn").addEventListener("click", ask);
  $("answerArea").addEventListener("click", (e) => { if (e.target.closest("[data-ask]")) ask(); });
}

// --------------------------------------------------------------------------------------------- History
function initHistory() {
  const PAGE = 25;
  const params = new URLSearchParams(location.search);
  const state = { mode: params.get("mode") || "", status: params.get("status") || "", q: params.get("q") || "", mine: params.get("mine") === "1" ? "1" : "",
    dataset: params.get("dataset") || "" };
  let rows = [], more = true;
  $("mine").checked = Boolean(state.mine);
  $("ds").value = state.dataset;
  const dsTitle = Object.fromEntries([...$("ds").options].filter((o) => o.value).map((o) => [o.value, o.textContent]));
  const manyDatasets = Object.keys(dsTitle).length > 1;

  const sel = $("st");
  Object.entries(STATUS).forEach(([k, [label]]) => { const o = document.createElement("option"); o.value = k; o.textContent = label; sel.appendChild(o); });
  sel.value = state.status; $("hq").value = state.q;
  const segs = document.querySelectorAll("[data-mode]");
  const paint = () => segs.forEach((b) => b.setAttribute("aria-pressed", String(b.dataset.mode === state.mode)));
  paint();

  const query = (before) => {
    const p = new URLSearchParams({ limit: PAGE });
    if (state.mode) p.set("mode", state.mode);
    if (state.status) p.set("status", state.status);
    if (state.q) p.set("q", state.q);
    if (state.mine) p.set("mine", "1");
    if (state.dataset) p.set("dataset", state.dataset);
    if (before) p.set("before", before);
    return `/api/runs?${p}`;
  };
  const syncUrl = () => {
    const p = new URLSearchParams();
    ["mode", "status", "q", "mine", "dataset"].forEach((k) => state[k] && p.set(k, state[k]));
    const rp = new URLSearchParams(location.search).get("replay");
    if (rp) p.set("replay", rp);
    history.replaceState(null, "", `${location.pathname}${p.toString() ? "?" + p : ""}`);
  };
  const filtered = () => Boolean(state.mode || state.status || state.q || state.mine || state.dataset);

  const render = () => {
    const panel = $("runsPanel");
    if (!rows.length) {
      panel.innerHTML = filtered()
        ? `<div class="pad stack-s"><p>No runs match this filter.</p><button type="button" class="btn" data-clear>Clear the filters</button></div>`
        : `<div class="pad stack-s"><p>No runs yet.</p><p>Every build, question and ops drill lands here with its full record, so you can replay it for free.</p><a class="btn primary" href="/build">Build your first table</a></div>`;
      return;
    }
    panel.innerHTML = `<table class="tbl"><thead><tr><th scope="col">Started (UTC)</th><th scope="col">Run</th><th scope="col">Request</th><th scope="col">Status</th>` +
      `<th scope="col" class="num">Tokens</th><th scope="col" class="num">Cost</th><th scope="col"><span class="sr">Actions</span></th></tr></thead><tbody>` +
      rows.map((r) => {
        const u = r.usage || {};
        const ds = manyDatasets && r.dataset ? `<br><span class="label">${esc(dsTitle[r.dataset] || r.dataset)}</span>` : "";
        return `<tr><td class="measured cool">${esc(day(r.ts))}</td><td><span>${esc(MODE_LABEL[r.mode] || r.mode)}</span><br><span class="measured">${esc(r.run_id.slice(-6))}</span>${ds}</td>` +
          `<td><a href="/runs/${esc(r.run_id)}">${esc(cut(r.request, 110))}</a></td><td>${statusChip(r.status)}</td>` +
          `<td class="num measured">${u.total_tokens ? num(u.total_tokens) : fill("none")}</td>` +
          `<td class="num measured">${u.dollars != null ? "$" + Number(u.dollars).toFixed(2) : fill("n/a")}</td>` +
          `<td class="actions"><button type="button" class="btn" data-replay="${esc(r.run_id)}" aria-label="Replay run ${esc(r.run_id)}">Replay</button></td></tr>`;
      }).join("") + `</tbody></table><div class="pad-s"><button type="button" class="btn" data-older ${more ? "" : "disabled"}>${more ? "Load older runs" : "No older runs"}</button></div>`;
  };

  const load = async (append) => {
    if (!append) $("runsPanel").innerHTML = skeleton(4, "Loading runs");
    const btn = document.querySelector("[data-older]");
    if (append && btn) busy(btn, true, "Loading…");
    try {
      const page = await getJSON(query(append && rows.length ? rows[rows.length - 1].ts : null));
      rows = append ? rows.concat(page) : page;
      more = page.length === PAGE;
      render();
    } catch (e) {
      if (append && btn) { busy(btn, false); btn.insertAdjacentHTML("afterend", ` <span class="bad" role="alert">${esc(e.message)}</span>`); return; }
      $("runsPanel").innerHTML = errorBox("Couldn’t load runs", whyFailed(e, "The run list didn’t come back from the server. Your runs are safe."));
    }
  };

  const setFilter = (k, v) => { state[k] = v; paint(); syncUrl(); load(false); };
  segs.forEach((b) => b.addEventListener("click", () => setFilter("mode", b.dataset.mode)));
  sel.addEventListener("change", () => setFilter("status", sel.value));
  $("mine").addEventListener("change", () => setFilter("mine", $("mine").checked ? "1" : ""));
  $("ds").addEventListener("change", () => setFilter("dataset", $("ds").value));
  let t = null;
  $("hq").addEventListener("input", () => { clearTimeout(t); t = setTimeout(() => setFilter("q", $("hq").value.trim()), 350); });
  $("filters").addEventListener("submit", (e) => { e.preventDefault(); clearTimeout(t); setFilter("q", $("hq").value.trim()); });
  $("runsPanel").addEventListener("click", (e) => {
    if (e.target.closest("[data-older]")) load(true);
    else if (e.target.closest("[data-retry]")) load(false);
    else if (e.target.closest("[data-clear]")) { state.mode = state.status = state.q = state.mine = state.dataset = ""; sel.value = ""; $("hq").value = ""; $("mine").checked = false; $("ds").value = ""; paint(); syncUrl(); load(false); }
    else if (e.target.closest("[data-replay]")) replay(e.target.closest("[data-replay]").dataset.replay);
  });

  // Replay: a stored run played back event by event (1x or 4x), with pause, restart and a progress bar.
  const rp = { events: [], i: 0, timer: null, speed: 1, playing: false, trail: new Trail($("rpTrail")) };
  const stopTimer = () => { clearTimeout(rp.timer); rp.timer = null; };
  const show = () => {
    const n = rp.events.length;
    $("rpTrack").setAttribute("aria-valuemax", n); $("rpTrack").setAttribute("aria-valuenow", rp.i);
    $("rpTrack").firstElementChild.style.transform = `scaleX(${n ? rp.i / n : 0})`;
    $("rpCount").textContent = `Event ${rp.i} of ${n}, played from the stored record`;
    $("rpToggle").textContent = rp.playing ? "Pause" : rp.i >= n ? "Play again" : "Play";
  };
  const step = () => {
    if (!rp.playing) return;
    if (rp.i >= rp.events.length) { rp.playing = false; show(); announce("Replay finished"); return; }
    const ev = rp.events[rp.i++];
    if (ev.type === "_person") rp.trail.person(ev.status, ev.ts, ev.decision); else rp.trail.add(ev);
    show();
    rp.timer = setTimeout(step, 520 / rp.speed);
  };
  const play = () => { if (rp.i >= rp.events.length) { rp.i = 0; rp.trail.clear(); } rp.playing = true; stopTimer(); step(); };
  $("rpToggle").addEventListener("click", () => { if (rp.playing) { rp.playing = false; stopTimer(); show(); } else play(); });
  $("rpRestart").addEventListener("click", () => { stopTimer(); rp.i = 0; rp.trail.clear(); play(); });
  document.querySelectorAll("[data-speed]").forEach((b) => b.addEventListener("click", () => {
    rp.speed = Number(b.dataset.speed);
    document.querySelectorAll("[data-speed]").forEach((x) => x.setAttribute("aria-pressed", String(x === b)));
  }));
  async function replay(runId) {
    stopTimer();
    const panel = $("replayPanel");
    panel.classList.remove("hidden");
    $("rpId").textContent = runId; rp.trail.clear(); $("rpCount").textContent = "Loading the stored run…";
    panel.scrollIntoView({ block: "start" });
    const p = new URLSearchParams(location.search); p.set("replay", runId); history.replaceState(null, "", `${location.pathname}?${p}`);
    try {
      const d = await getJSON(`/api/runs/${encodeURIComponent(runId)}`);
      rp.events = withPersonRows(d);
      rp.i = 0;
      if (reducedMotion()) { rp.events.forEach((ev) => (ev.type === "_person" ? rp.trail.person(ev.status, ev.ts, ev.decision) : rp.trail.add(ev))); rp.i = rp.events.length; show(); }
      else play();
    } catch (e) { $("rpCount").textContent = `Couldn’t load ${runId}: ${e.message}`; }
  }

  load(false);
  const rpId = params.get("replay");
  if (rpId) replay(rpId);
}

// Stored events plus a person row for each status a person caused, in sequence order.
function withPersonRows(d) {
  const persons = (d.statuses || []).filter((s) => ["spec_confirmed", "promoting", "rejected", "rolled_back", "resolved"].includes(s.status))
    .map((s) => ({ type: "_person", seq: s.seq, ts: s.ts, status: s.status, decision: d.decision }));
  return (d.events || []).filter((e) => e.type !== "tool_result").concat(persons).sort((a, b) => (a.seq ?? 0) - (b.seq ?? 0));
}

// --------------------------------------------------------------------------------------------- Run page
function initRun(runId) {
  const root = $("runRoot");
  let d = null;
  const load = async () => {
    root.innerHTML = `<section class="panel">${skeleton(4, "Loading the run")}</section>`;
    try { d = await getJSON(`/api/runs/${encodeURIComponent(runId)}`); }
    catch (e) {
      root.innerHTML = `<section class="panel">${e.status === 404
        ? `<div class="pad stack-s" role="alert"><span class="chip bad">No such run</span><p>There is no run called ${esc(runId)}. It may be from another deployment.</p><a class="btn" href="/history">Open History</a></div>`
        : errorBox(d && d.mode === "ops" ? "Couldn’t load this ops run" : "Couldn’t load this run", whyFailed(e, "The server didn’t send the run record. The run itself is safe in the run log; dev and prod are unchanged."))}</section>`;
      return;
    }
    render();
  };
  root.addEventListener("click", (e) => { if (e.target.closest("[data-retry]")) load(); });

  function cells(items) {
    return `<div class="panels cols-4">${items.map(([label, value, sub]) => `<div class="cell"><span class="label">${esc(label)}</span>${value}${sub ? `<span class="label">${esc(sub)}</span>` : ""}</div>`).join("")}</div>`;
  }

  function render() {
    const s = d.summary || {}, res = s.result || {}, u = usageBits(s.usage, s.seconds);
    const tokens = u.tokens ? `<span class="reading-s">${u.tokens}</span>` : fill("from the run record");
    const elapsed = u.elapsed ? `<span class="reading-s">${u.elapsed}</span>` : fill("from the run record");
    const liveBanner = d.live && !d.live.done
      ? `<div class="note person" role="status">This run is still going. <a href="${d.mode === "build" ? `/build?run=${esc(runId)}` : "#timeline"}">Watch it live</a>; this page shows the record so far.</div>` : "";
    if (d.mode === "ops") return renderOps(s, res, tokens, elapsed, liveBanner);
    if (d.mode === "explore") return renderExplore(s, res, tokens, elapsed);
    const all = d.events.filter((e) => e.type === "checks");
    const fast = (all.filter((e) => e.tier === "fast").pop() || {}).checks || [];
    const slow = (all.filter((e) => e.tier === "slow").pop() || {}).checks || [];
    const checks = fast.concat(slow), passed = checks.filter((c) => c.passed).length;
    const rowsDev = (() => { const c = slow.find((x) => x.name === "pipeline_update_succeeds"); const m = c && /rows written: \{[^}]*?:\s*(\d+)/.exec(c.details); return m ? m[1] : null; })();
    const name = res.output_name || (s.spec || {}).output_name || "";
    const title = name ? name.replace(/_/g, " ").replace(/^./, (c) => c.toUpperCase()) : "Build";
    root.innerHTML = `
      <div class="page-head"><div class="row"><h1>${esc(title)}</h1>${statusChip(d.status)}</div>${name ? `<span class="measured cool">gold.${esc(name)}</span>` : ""}</div>
      ${liveBanner}
      <blockquote><span class="label person">Your request</span> ${esc(s.request)}</blockquote>
      ${cells([["Checks passed", checks.length ? `<span class="reading">${passed} of ${checks.length}</span>` : fill("no checks ran"), checks.length ? `${fast.length} on the warehouse, ${slow.length} on the dev pipeline` : ""],
        ["Rows written in dev", rowsDev ? `<span class="reading-s">${num(rowsDev)}</span>` : fill(slow.length ? "not reported" : "the dev pipeline didn't run"), ""],
        ["Tokens", tokens, u.cost ? `${u.cost} at list price` : ""], ["Elapsed", elapsed, ""]])}
      <nav class="tabs" aria-label="Run sections">
        <a href="#approval" data-tab="approval">${d.status === "promoted" || d.status === "rolled_back" ? "Promotion" : "Approval"}</a><a href="#timeline" data-tab="timeline">Timeline</a><a href="#spec" data-tab="spec">Spec</a>
      </nav>
      <div data-pane="approval">${approvalPane(s, res, rowsDev)}</div>
      <section class="panel pad stack-s" data-pane="timeline" aria-label="Timeline"><ol class="trail" id="tl"></ol><a class="btn" href="/history?replay=${esc(runId)}">Replay this run</a></section>
      <section class="panels" data-pane="spec" aria-label="Spec">${s.spec ? specFormHtml(s.spec, Object.fromEntries(checks.map((c) => [c.name, c.passed])), false) : `<div class="pad"><p>This run has no confirmed spec.</p></div>`}</section>`;
    fillTimeline($("tl"));
    tabs();
    wireDecision();
  }

  function approvalPane(s, res, rowsDev) {
    const docs = Object.entries(d.column_comments || {}).map(([c, t]) => `<tr><td class="measured">${esc(c)}</td><td>${esc(t)}</td></tr>`).join("");
    const exps = (d.expectations || []).map((x) => `<tr><td><span class="measured">${esc(x.name)}</span><br><span class="measured muted">${esc(x.expr || x.expression || "")}</span></td><td class="label">${esc(x.action || "")}</td></tr>`).join("");
    const file = d.rendered_prod_file
      ? `<section class="stack-s" aria-labelledby="file-h"><div class="panel-head"><h2 id="file-h">What will be written to prod</h2>${d.artifact_hash ? `<span class="label">Fingerprint <span class="measured cool">${esc(d.artifact_hash.slice(0, 12))}…</span></span>` : ""}</div>
         <span class="measured">/Workspace/Shared/lakehouse-agent/prod/analyst/${esc(res.output_name || "")}.sql</span>
         <pre class="code" tabindex="0">${esc(d.rendered_prod_file)}</pre></section>`
      : `<section class="panel pad"><p>Nothing to promote: this run ended before the builder produced a table (${esc(statusLabel(d.status))}).</p></section>`;
    return `<div class="split"><div class="stack">${file}
        ${docs ? `<section class="panels" aria-labelledby="docs-h"><div class="pad-s"><h2 id="docs-h">Column docs</h2></div><table class="tbl"><thead><tr><th scope="col">Column</th><th scope="col">Comment</th></tr></thead><tbody>${docs}</tbody></table></section>` : ""}
      </div><aside class="stack-s">
        <section class="panel pad stack-s" aria-labelledby="dec-h" id="decision">${decisionHtml(s, res, rowsDev)}</section>
        <section class="panels" aria-labelledby="sh-h"><div class="pad-s"><h2 id="sh-h">Status record</h2></div><div class="pad-s"><ol class="trail compact" id="statusTrail"></ol></div></section>
        ${exps ? `<section class="panels" aria-labelledby="ex-h"><div class="pad-s"><h2 id="ex-h">Expectations in prod</h2></div><table class="tbl"><tbody>${exps}</tbody></table></section>` : ""}
      </aside></div>`;
  }

  // No passcode (owner's decision, 12/8): the name typed and this browser's session are recorded with the decision.
  const approvalFields = (signLabel) =>
    signLabel ? `<div class="field person-field"><label for="nm">${signLabel}</label><input id="nm" class="input" name="approver" value="analyst" autocomplete="name"><span class="help">Recorded with the decision, along with this browser's session.</span></div>` : "";

  function decisionHtml(s, res, rowsDev) {
    const st = d.status, promo = res.promotion || {};
    if (st === "awaiting_approval") {
      if (!d.artifact_hash) return `<h2 id="dec-h">Your decision</h2><p class="note bad" role="alert">This run has no fingerprint (it was built before approvals were bound), so it can't be approved. Rebuild it.</p>`;
      return `<h2 id="dec-h">Your decision</h2><div class="stack-s" data-decide>
        <p>Approving writes this file into the prod pipeline and runs one update. The fingerprint has to match what was checked.</p>
        ${approvalFields("Approved by")}
        <button type="button" class="btn primary sign" data-act="approve">Approve and promote</button>
        <button type="button" class="btn danger" data-act="reject">Reject</button><div data-out role="status"></div></div>`;
    }
    if (st === "promoting") return `<h2 id="dec-h">Promoting</h2><div class="stack-s" role="status"><span class="chip cool">The prod pipeline is updating</span><span class="skel"></span><span class="skel"></span><p>Reload in a minute or two.</p></div>`;
    const rollback = `${approvalFields(null)}<button type="button" class="btn danger" data-act="rollback">Roll back</button><p class="label">Takes the file out of the prod pipeline and drops the gold table.</p><div data-out role="status"></div>`;
    if (st === "promoted") return `<h2 id="dec-h">Promoted</h2><div class="stack-s" data-decide>
        ${promo.rows != null ? `<span class="reading-s">${esc(num(promo.rows))} rows</span>` : ""}
        <p>Written to prod${promo.table ? ` as <span class="measured cool">${esc(promo.table)}</span>` : ""}. The prod pipeline update finished${promo.state ? ` as ${esc(promo.state)}` : ""}.</p>${rollback}</div>`;
    if (st === "promote_failed") return `<h2 id="dec-h">Prod update failed</h2><div class="stack-s" role="alert" data-decide><span class="chip bad">Promotion failed</span>
        <p>Nothing changed in prod and the dev table is still there. The pipeline said: ${promo.error ? `<span class="measured">${esc(cut(promo.error, 400))}</span>` : fill("error from the prod update")}</p>${rollback}</div>`;
    const ended = { rejected: "Rejected. Nothing was promoted; the dev table stays for you to read.", rolled_back: "Rolled back. The file is out of the prod pipeline and the gold table was dropped.",
      escalated: `Escalated to you: ${esc(s.reason || (d.events.find((e) => e.type === "done") || {}).reason || "the agents couldn't finish within their limits")}. Nothing was promoted.`,
      failed: "The run failed, so there is nothing to approve. The timeline shows the error.", building: "Still building. Watch it live from the banner above.",
      created: "The request was never read into a spec, so nothing was built.", spec_confirmed: "Confirmed, but the build never started.",
      discarded: "Discarded: a newer spec replaced this draft. Nothing was built." }[st];
    if (st === "awaiting_spec_confirmation") return `<h2 id="dec-h">Never confirmed</h2><div class="stack-s" role="status">
        <p>This spec was read from your request but never confirmed, so nothing was built and there is nothing to approve.</p>
        <a class="btn primary" href="/build?draft=${esc(runId)}">Continue on Build</a></div>`;
    return `<h2 id="dec-h">${st === "escalated" ? "Escalated to you" : "Decision"}</h2><div class="stack-s" role="status"><p>${ended || esc(statusLabel(st))}</p>${d.decision ? `<p class="label">${esc(d.decision.decision)} by ${esc(d.decision.approver)}, ${esc(day(d.decision.ts))} UTC</p>` : ""}</div>`;
  }

  function wireDecision() {
    const box = root.querySelector("[data-decide]");
    if (!box) return;
    box.addEventListener("click", async (e) => {
      const btn = e.target.closest("[data-act]");
      if (!btn) return;
      const act = btn.dataset.act;
      box.querySelectorAll("[data-act]").forEach((b) => (b.disabled = true));
      const out = box.querySelector("[data-out]");
      out.innerHTML = act === "approve" ? `<span class="chip cool">Promoting through the prod pipeline, 1 to 3 minutes</span>` : act === "rollback" ? `<span class="chip cool">Rolling back, 1 to 3 minutes</span>` : "";
      const base = d.mode === "ops" ? `/api/ops/runs/${runId}` : `/api/runs/${runId}`;
      try {
        await postJSON(`${base}/${act}`, { approver: $("nm") ? $("nm").value : "analyst", artifact_hash: d.artifact_hash || "" });
        announce(act === "approve" ? "Approved" : act === "reject" ? "Rejected" : "Rolled back");
        await load();
      } catch (err) {
        const nothing = act === "rollback" ? "Nothing was rolled back." : d.mode === "ops" || act === "reject" ? "Nothing was recorded." : "Nothing was promoted.";
        out.innerHTML = `<p class="note bad" role="alert">${esc(err.message)} ${nothing}</p>`;
        box.querySelectorAll("[data-act]").forEach((b) => (b.disabled = false));
      }
    });
  }

  function fillTimeline(ol, opts = {}) {
    if (!ol) return;
    const t = new Trail(ol, opts);
    withPersonRows(d).forEach((ev) => (ev.type === "_person" ? t.person(ev.status, ev.ts, d.decision) : t.add(ev)));
    const st = $("statusTrail");
    if (st) (d.statuses || []).forEach((x) => {
      const who = ["spec_confirmed", "promoting", "rejected", "rolled_back", "resolved"].includes(x.status) ? "You" : "Agent";
      const li = document.createElement("li");
      li.className = who === "You" ? "signed" : "";
      li.innerHTML = `<span class="when measured cool" title="${esc(x.ts)} UTC">${esc(hhmmss(x.ts))}</span><div class="what"><span class="who ${who === "You" ? "person" : "cool"}">${who}</span><span>${esc(statusLabel(x.status))}</span></div>`;
      st.appendChild(li);
    });
    if (d.live && !d.live.done) {  // follow the live run from where the stored record ends
      const tail = new Trail(ol, { follow: false });
      const asTime = (ts) => Date.parse(/[zZ]|[+-]\d\d:\d\d$/.test(ts) ? ts : String(ts).replace(" ", "T") + "Z");
      const stored = d.events.length ? asTime(d.events[d.events.length - 1].ts) : 0;
      openStream(`/api/streams/${encodeURIComponent(d.live.sid)}?after=0`, {
        onEvent: (ev) => { if (!(asTime(ev.ts) <= stored)) { tail.add(ev); milestone(ev); } },
        onEnd: () => setTimeout(load, 1500),
        onDrop: (reconnect) => dropRow(tail, reconnect),
      });
    }
  }

  function tabs() {
    const names = ["approval", "timeline", "spec"];
    const show = () => {
      const cur = names.includes(location.hash.slice(1)) ? location.hash.slice(1) : "approval";
      root.querySelectorAll("[data-tab]").forEach((a) => (a.dataset.tab === cur ? a.setAttribute("aria-current", "page") : a.removeAttribute("aria-current")));
      root.querySelectorAll("[data-pane]").forEach((p) => p.classList.toggle("hidden", p.dataset.pane !== cur));
    };
    window.onhashchange = show;
    show();
  }

  function renderOps(s, res, tokens, elapsed, liveBanner) {
    const dg = res.diagnosis || {};
    const checks = d.events.filter((e) => e.type === "checks");
    const opsChecks = (checks.filter((e) => e.tier === "ops").pop() || {}).checks || [];
    const slowChecks = (checks.filter((e) => e.tier === "slow").pop() || {}).checks || [];
    const after = slowChecks.length ? slowChecks : opsChecks;
    const passed = after.filter((c) => c.passed).length;
    const title = dg.category ? `${dg.category.replace(/_/g, " ").replace(/^./, (c) => c.toUpperCase())}${dg.affected_column ? ` on ${dg.affected_column}` : ""}` : "Ops investigation";
    root.innerHTML = `
      <div class="page-head"><div class="row"><h1>${esc(title)}</h1>${statusChip(d.status)}</div>
        <p class="lead">${dg.category ? "The agent named the fault, fixed it in dev and checked the fix. Prod was never touched." : "The investigation didn't reach a diagnosis. The timeline shows why."}</p></div>
      ${liveBanner}
      <blockquote><span class="label person">What you reported</span> ${esc(s.request)}</blockquote>
      <div class="split"><div class="stack">
        <section class="panels" aria-labelledby="dx-h"><div class="pad-s panel-head"><h2 id="dx-h">Diagnosis</h2>${dg.category ? `<span class="chip cool measured">${esc(dg.category)}</span>` : ""}</div>
          <div class="pad"><dl class="facts">
            <dt>Affected column</dt><dd>${dg.affected_column ? `<span class="measured">${esc(dg.affected_column)}</span>` : fill("not named")}</dd>
            <dt>Evidence</dt><dd>${esc(dg.evidence) || fill("no evidence recorded")}</dd>
            <dt>Root cause</dt><dd>${esc(dg.root_cause) || fill("not named")}</dd>
            <dt>Fix</dt><dd>${esc(dg.fix_summary) || fill("no fix proposed")}</dd>
            <dt>Tokens</dt><dd>${tokens}</dd><dt>Elapsed</dt><dd>${elapsed}</dd>
          </dl></div></section>
        ${res.patch_diff ? `<section class="stack-s" aria-labelledby="diff-h"><div class="panel-head"><h2 id="diff-h">Change to dev <span class="measured">silver/trips.sql</span></h2><span class="label">Written to dev only</span></div><pre class="code diff" tabindex="0">${diffHtml(res.patch_diff)}</pre></section>` : ""}
        ${after.length ? `<section class="panels" aria-labelledby="chk-h"><div class="pad-s panel-head"><h2 id="chk-h">${slowChecks.length ? "Checks after the fix ran in dev" : "Ops checks"}</h2><span class="reading-s">${passed} of ${after.length}</span></div>
          <table class="tbl"><thead><tr><th scope="col">Check</th><th scope="col">What it found</th><th scope="col">Result</th></tr></thead><tbody>
          ${after.map((c) => `<tr><td class="measured cool">${esc(c.name)}</td><td>${esc(cut(c.details, 240))}</td><td>${c.passed ? "<span class=\"chip ok\">Passed</span>" : "<span class=\"chip bad\">Failed</span>"}</td></tr>`).join("")}</tbody></table></section>` : ""}
      </div><aside class="stack-s">
        <section class="panel pad stack-s" aria-labelledby="dec-h">${opsDecisionHtml(s, res)}</section>
        <section class="panels" aria-labelledby="tl-h"><div class="pad-s"><h2 id="tl-h">What the agent did</h2></div><div class="pad-s stack-s"><ol class="trail compact" id="tl"></ol><a href="/history?replay=${esc(runId)}">Replay this run</a></div></section>
      </aside></div>`;
    fillTimeline($("tl"));
    wireDecision();
  }

  function opsDecisionHtml(s, res) {
    const head = `<h2 id="dec-h">Your sign-off</h2><p>Prod is unaffected. The fault was planted in dev data and the fix lives in dev.</p>`;
    if (d.status === "awaiting_approval") {
      if (!d.artifact_hash) return head + `<p class="note bad" role="alert">This run has no fingerprint, so it can't be approved.</p>`;
      return head + `<div class="stack-s" data-decide>${approvalFields("Signed by")}
        <button type="button" class="btn primary sign" data-act="approve">Approve the dev fix</button>
        <button type="button" class="btn danger" data-act="reject">Reject</button><div data-out role="status"></div></div>`;
    }
    if (d.status === "resolved") return head + `<div class="stack-s" role="status"><p>${esc((res.ops_decision || {}).resolution || "Resolved in dev.")} A finding was saved, so the next investigation starts from it.</p>${(res.ops_decision || {}).finding_id ? `<span class="measured cool">finding ${esc(res.ops_decision.finding_id.slice(0, 8))}</span>` : ""}</div>`;
    if (d.status === "rejected") return head + `<div class="stack-s" role="status"><p>Rejected. The dev patch was undone if nothing replaced it since. Reset dev data on the Ops page to start clean.</p></div>`;
    return head + `<div class="stack-s" role="status"><p>${esc(statusLabel(d.status))}${s.reason ? `: ${esc(s.reason)}` : ""}. There is nothing to sign.</p></div>`;
  }

  function renderExplore(s, res, tokens, elapsed) {
    root.innerHTML = `<div class="page-head"><div class="row"><h1>A question</h1>${statusChip(d.status)}</div></div>
      <blockquote><span class="label person">You asked</span> ${esc(s.request)}</blockquote>
      ${res.answer ? answerHtml(null, res, d.status, "") : `<section class="panel pad"><p>No answer was recorded (${esc(statusLabel(d.status))}).</p></section>`}
      <section class="panel pad stack-s" aria-label="Timeline"><h2>How the agent got this</h2><dl class="facts"><dt>Tokens</dt><dd>${tokens}</dd><dt>Elapsed</dt><dd>${elapsed}</dd></dl><ol class="trail" id="tl"></ol><a class="btn" href="/history?replay=${esc(runId)}">Replay this run</a></section>`;
    fillTimeline($("tl"));
  }

  load();
}

// --------------------------------------------------------------------------------------------- Ops
const PIPE_CHIP = { IDLE: ["Idle", "ok"], RUNNING: ["Running", "cool"], FAILED: ["Failed", "bad"], DELETED: ["Deleted", "bad"] };

function initOps() {
  let active = [];
  const pipeCell = (title, p) => {
    if (!p || p.error) return `<div class="cell"><div class="panel-head"><h2>${title}</h2><span class="chip bad">Unknown</span></div><span class="label">${esc(p ? p.error : "no status")}</span></div>`;
    const [label, cls] = PIPE_CHIP[p.state] || [String(p.state || "Unknown").toLowerCase().replace(/^./, (c) => c.toUpperCase()), ""];
    const last = (p.updates || [])[0];
    return `<div class="cell"><div class="panel-head"><h2>${title}</h2><span class="chip ${cls}">${esc(label)}</span></div>` +
      `<span class="measured cool">${esc(p.name || "")}</span><span class="label">${last ? `Last update ${esc(last.state)}` : "No updates yet"}</span>` +
      (p.last_error ? `<span class="label bad">${esc(cut(p.last_error, 160))}</span>` : "") + "</div>";
  };
  const primary = () => {  // one primary: Investigate once a fault is planted, Plant fault before that
    $("investigateBtn").classList.toggle("primary", active.length > 0);
    $("injectBtn").classList.toggle("primary", active.length === 0);
  };
  const loadHealth = async () => {
    try {
      const s = await getJSON("/api/ops/status");
      active = s.faults || [];
      $("health").innerHTML = `<div class="panels cols-3">${pipeCell("Dev pipeline", s.dev)}${pipeCell("Prod pipeline", s.prod)}` +
        `<div class="cell"><span class="label">Faults planted in dev</span><span class="reading">${active.length}</span>${s.faults_error ? `<span class="label bad">${esc(s.faults_error)}</span>` : ""}</div></div>`;
      $("planted").innerHTML = active.length
        ? `<table class="tbl"><thead><tr><th scope="col">Fault</th><th scope="col">File</th></tr></thead><tbody>${active.map((f) =>
          `<tr><td><span>${esc(f.fault_type)}</span><br><span class="label">${esc(f.details || "")} ${esc(day(f.ts))}</span></td><td class="measured cool">${esc((f.file || "").split("/").pop())}</td></tr>`).join("")}</tbody></table>`
        : `<div class="pad-s stack-xs"><p>Nothing planted. Dev data matches the January 2024 source.</p><p class="label">Pick a fault above and plant it to start a drill.</p></div>`;
      primary();
    } catch (e) {
      $("health").innerHTML = `<section class="panel">${errorBox("Couldn’t reach the pipelines", "The pipeline status call failed, so health is unknown. Nothing was planted or changed.")}</section>`;
      $("planted").innerHTML = `<div class="pad-s"><p class="bad">Unknown until the status call works.</p></div>`;
    }
  };
  $("health").addEventListener("click", (e) => { if (e.target.closest("[data-retry]")) { $("health").innerHTML = `<section class="panel">${skeleton(3, "Loading pipeline health")}</section>`; loadHealth(); } });
  document.querySelectorAll(".choice input").forEach((r) => r.addEventListener("change", () =>
    document.querySelectorAll(".choice").forEach((c) => c.classList.toggle("on", c.querySelector("input").checked))));

  const write = async (btn, path, body, busyText, okText) => {
    busy(btn, true, busyText);
    $("opsOut").innerHTML = "";
    try {
      const out = await postJSON(path, body);
      $("opsOut").innerHTML = `<p class="note" role="status">${esc(okText(out))}</p>`;
      announce(okText(out));
    } catch (e) {
      $("opsOut").innerHTML = `<p class="note bad" role="alert">${esc(e.message)} Nothing was planted or reset.</p>`;
    }
    busy(btn, false);
    loadHealth();
  };
  $("injectBtn").addEventListener("click", () => {
    const t = document.querySelector(".choice input:checked").value;
    write($("injectBtn"), "/api/ops/inject", { fault_type: t }, "Planting…",
      (o) => `Planted ${o.fault_type || t} in ${String(o.file || "").split("/").pop() || "a dev file"}${o.update_id ? "; a dev pipeline update started" : ""}.`);
  });
  $("resetBtn").addEventListener("click", () => {
    if (!confirm("Remove every planted file and fully refresh the dev pipeline? It is billable and takes several minutes.")) return;
    write($("resetBtn"), "/api/ops/reset", {}, "Resetting…", (o) => `Reset: ${(o.removed_files || []).length} planted file(s) removed; a full dev refresh started.`);
  });

  $("investigateBtn").addEventListener("click", async () => {
    busy($("investigateBtn"), true, "Investigating…");
    $("invStream").classList.remove("hidden"); $("invDone").classList.add("hidden");
    const trail = new Trail($("trail"));
    trail.clear();
    let runId = null;
    try {
      const { ticket } = await postJSON("/api/stream-ticket", { purpose: "ops" });
      openStream(`/api/ops/run?ticket=${encodeURIComponent(ticket)}&critic=${$("critic").checked}&request=${encodeURIComponent($("opsReq").value)}`, {
        onEvent: (ev) => {
          if (ev.type === "run") { runId = ev.run_id; trail.opts.ctaHref = `/runs/${runId}`; }
          trail.add(ev); milestone(ev);
          if (ev.type === "done") {
            const dg = ((ev.summary || {}).result || {}).diagnosis;
            $("invDone").classList.remove("hidden");
            $("invDone").innerHTML = dg
              ? `<div class="row"><span class="label">Diagnosis</span><span class="chip cool measured">${esc(dg.category)}</span>${dg.affected_column ? `<span class="label">on</span><span class="measured">${esc(dg.affected_column)}</span>` : ""}</div>
                 <p>${ev.status === "awaiting_approval" ? "Fixed in dev and checked. It needs your sign-off." : esc(`${statusLabel(ev.status)}${ev.reason ? ": " + ev.reason : ""}`)}</p>
                 ${runId ? `<a class="btn primary" href="/runs/${esc(runId)}">Review the fix</a>` : ""}`
              : `<p>${esc(statusLabel(ev.status))}${ev.reason ? `: ${esc(ev.reason)}` : ""}</p>${runId ? `<a class="btn" href="/runs/${esc(runId)}">Open the run</a>` : ""}`;
            $("investigateBtn").classList.remove("primary");
          }
        },
        onEnd: () => { busy($("investigateBtn"), false); loadHealth(); },
        onDrop: (reconnect) => { dropRow(trail, reconnect); busy($("investigateBtn"), false); },
      });
    } catch (e) {
      $("invStream").classList.add("hidden");
      $("invDone").classList.remove("hidden"); $("invDone").innerHTML = `<p class="note bad" role="alert">${esc(e.message)}</p>`;
      busy($("investigateBtn"), false);
    }
  });
  loadHealth();
}

// --------------------------------------------------------------------------------------------- Session
// What this browser's session did, newest first (agent_ops.session_actions), each with its run's current status. The
// resume link opens the same session in another browser; "Start a new session" gives this browser an empty one.
const ACTION_TEXT = {
  spec_requested: (p) => ["You asked for a table", p.request],
  spec_confirmed: (p) => [`You confirmed the spec${p.output_name ? ` for ${p.output_name}` : ""}`,
    (p.changes || []).length ? `You changed: ${p.changes.join("; ")}` : "Confirmed as the agent read it, no changes."],
  draft_discarded: () => ["You replaced a draft spec with a new one", ""],
  build_started: (p) => [`You started the build${p.critic === false ? " without the critic" : ""}`, p.output_name || ""],
  explore_asked: (p) => ["You asked a question", p.request],
  ops_started: (p) => ["You started an ops investigation", p.request],
  approved: (p) => [`You approved${p.approver ? ` as ${p.approver}` : ""}`, p.artifact_hash ? `Fingerprint ${p.artifact_hash}…` : ""],
  rejected: (p) => [`You rejected${p.approver ? ` as ${p.approver}` : ""}`, ""],
  rolled_back: () => ["You rolled back the promotion", ""],
  fault_injected: (p) => [`You planted ${(p.fault_type || "a fault").replace(/_/g, " ")} in dev`, p.file || ""],
  fault_reset: (p) => ["You reset the dev data", p.removed != null ? `${p.removed} planted file(s) removed` : ""],
  dataset_selected: (p) => [`You switched to ${p.title || p.dataset}`, ""],
};

function sessionRow(a) {
  const [what, detail] = (ACTION_TEXT[a.kind] || (() => [String(a.kind || "").replace(/_/g, " "), ""]))(a.payload || {});
  const run = a.run_id ? `<span class="row"><a href="/runs/${esc(a.run_id)}">${esc(MODE_LABEL[a.mode] || "Run")} ${esc(a.run_id.slice(-6))}</a>${a.status ? statusChip(a.status) : ""}</span>` : "";
  return `<li class="signed"><span class="when measured cool" title="${esc(a.ts)} UTC">${esc(day(a.ts))}</span><div class="what">` +
    `<span class="who person">You</span><span class="text">${esc(what)}</span>${detail ? `<span class="detail">${esc(cut(detail, 400))}</span>` : ""}${run}</div></li>`;
}

function initSession() {
  const load = async () => {
    $("sessionBody").innerHTML = skeleton(4, "Loading your session");
    let d;
    try { d = await getJSON("/api/session"); }
    catch (e) { $("sessionBody").innerHTML = errorBox("Couldn’t load your session", whyFailed(e, "The server didn’t send it. Nothing changed.")); return; }
    $("sessionLabel").textContent = d.label;
    $("resumeUrl").value = d.resume_url;
    const acts = d.actions || [];
    $("sessionCount").textContent = acts.length ? `${acts.length} step${acts.length === 1 ? "" : "s"}` : "";
    $("sessionBody").innerHTML = acts.length
      ? `<div class="pad"><ol class="trail">${acts.map(sessionRow).join("")}</ol></div>`
      : `<div class="pad stack-s"><p>Nothing yet in this session.</p><p>Build a table, ask a question or run an ops drill. Each step you take lands here, and the agents use your earlier results for follow-ups such as “the same, but for February”.</p><div class="row"><a class="btn primary" href="/build">Start a build</a><a class="btn" href="/explore">Ask a question</a></div></div>`;
  };
  $("sessionBody").addEventListener("click", (e) => { if (e.target.closest("[data-retry]")) load(); });
  $("copyResume").addEventListener("click", async () => {
    try { await navigator.clipboard.writeText($("resumeUrl").value); $("copyNote").textContent = "Copied."; }
    catch (e) { $("resumeUrl").select(); $("copyNote").textContent = "Select the link and copy it."; }
  });
  $("newSession").addEventListener("click", async () => {
    busy($("newSession"), true, "Starting…");
    try { await postJSON("/api/session/new", {}); announce("New session started"); location.href = "/"; }
    catch (e) { busy($("newSession"), false); $("copyNote").textContent = e.message; }
  });
  load();
}

// --------------------------------------------------------------------------------------------- Home
// The agent in the middle, six kinds of work around it, every card a real result. Nothing moves unless a run is
// live: then events play once as they arrive and stop at the end; Pause holds them, and they also hold while the
// tab is hidden or the hub is off screen. Reduced motion always shows the finished frame.
function initHome() {
  let view = null, paused = false, hidden = document.hidden, offscreen = false, queue = [], liveRun = null, stream = null;
  const checkRows = [];
  const canMove = () => !paused && !hidden && !offscreen && !reducedMotion();

  const job = (n, chipText, chipCls, body, href) => {
    const a = $(`job${n}`);
    a.querySelector("[data-chip]").className = `chip ${chipCls || ""}`;
    a.querySelector("[data-chip]").textContent = chipText;
    a.querySelector("[data-body]").innerHTML = body;
    if (href) a.href = href;
  };
  const steps = (names, state) => `<ol class="ministeps">${names.map((nm, i) => `<li class="${state[i] || ""}"${state[i] === "on" ? " aria-current=\"step\"" : ""}>${esc(nm)}</li>`).join("")}</ol>`;
  const pipe = (state) => `<div class="pipe">${["Source", "Transform", "Validate", "Load"].map((nm, i) => `<span class="${state[i] || ""}">${nm}</span>`).join("")}</div>`;

  function renderCards() {
    const b = view.build, o = view.ops, x = view.explore;
    if (b) {
      const sql = String(b.select_sql || "").split("\n").filter((l) => l.trim()).slice(0, 3).join("\n");
      job(1, b.critic === "approve" ? "Approved by critic" : statusLabel(b.status), b.critic === "approve" ? "ok" : (STATUS[b.status] || [])[1],
        `<pre class="mini-code">${esc(sql)}</pre>${steps(["Generate", "Validate", "Refine"], ["done", "done", "done"])}`, `/runs/${b.run_id}`);
      job(2, b.rows_in_dev != null ? "Ran in dev" : "Not run in dev", b.rows_in_dev != null ? "ok" : "",
        `${pipe(b.rows_in_dev != null ? ["done", "done", "done", "done"] : ["done", "done", "", ""])}<p>${b.rows_in_dev != null
          ? `Written, validated and run once in dev: <span class="measured">${esc(num(b.rows_in_dev))}</span> rows.` : "Runs once the warehouse checks pass."}</p>`, `/runs/${b.run_id}#approval`);
      const docs = Object.entries(b.column_comments || {}).slice(0, 2);
      job(5, docs.length ? "Written" : "Not written", docs.length ? "ok" : "",
        `${docs.length ? `<dl class="cols">${docs.map(([c, t]) => `<dt>${esc(c)}</dt><dd>${esc(cut(t, 60))}</dd>`).join("")}</dl>` : ""}<p>${Object.keys(b.column_comments || {}).length} column comments and ${b.expectations} expectations, written with the SQL.</p>`, `/runs/${b.run_id}#spec`);
    } else {
      [1, 2, 5].forEach((n) => job(n, "Not started", "", `<p>No build yet. Start one to fill this card.</p>`));
    }
    if (o && o.diagnosis) {
      const dg = o.diagnosis, waiting = o.status === "awaiting_approval";
      job(3, waiting ? "Waiting on you" : statusLabel(o.status), waiting ? "person" : (STATUS[o.status] || [])[1],
        `<p>Last ops run found <span class="measured">${esc(dg.category)}</span>${dg.affected_column ? ` on <span class="measured">${esc(dg.affected_column)}</span>` : ""}.</p>` +
        `<p class="measured small">${o.measured ? esc(cut(o.measured.replace(/^.*?confirmed by code:\s*/, ""), 140)) : fill("from the diagnosis")}</p>`, `/runs/${o.run_id}`);
      job(4, waiting ? "Fix proposed" : o.status === "resolved" ? "Fix approved" : "Fix rejected", o.status === "resolved" ? "ok" : "",
        `<p>${esc(cut(dg.fix_summary || dg.root_cause, 170))}</p>${o.checks_total ? `<p class="label">${o.checks_passed} of ${o.checks_total} checks passed after the fix</p>` : ""}`, `/runs/${o.run_id}`);
    } else {
      job(3, "Not started", "", `<p>No ops drill yet. Plant a fault on the Ops page.</p>`, "/ops");
      job(4, "Not started", "", `<p>Diagnoses and fixes land here.</p>`, "/ops");
    }
    if (x) {
      const big = (x.numbers || [])[0];
      job(6, x.verified === false || x.status === "answered_unverified" ? "Not verified" : "Verified", x.verified === false || x.status === "answered_unverified" ? "warn" : "ok",
        `<p>${esc(cut(x.request, 90))}</p>${big != null ? `<p><span class="measured">${esc(num(big))}</span></p>` : ""}<p class="small">${esc(cut(x.answer, 140))}</p>`, `/runs/${x.run_id}`);
    } else {
      job(6, "Not started", "", `<p>No questions yet.</p>`, "/explore");
    }
  }

  // The run the middle shows; the checks table always shows the same run.
  function focusRun() {
    if (liveRun) return { run_id: liveRun.run_id, status: liveRun.status || "building", mode: liveRun.mode };
    if (view.waiting) return view.waiting;
    if (view.build) return { ...view.build, mode: "build" };
    return view.latest;
  }

  function renderNode() {
    const node = $("node"), w = view.waiting, live = liveRun;
    const latest = focusRun();
    node.className = `node ${live ? "" : w ? "person" : "idle"}`;
    $("nodeRun").textContent = latest ? latest.run_id || "" : "";
    $("nodeChip").outerHTML = `<span id="nodeChip">${latest ? statusChip(latest.status) : "<span class=\"chip\">No runs yet</span>"}</span>`;
    if (live) {
      $("nodeNow").textContent = live.title || "Starting the run";
      $("nodeDetail").textContent = cut(live.detail || "", 140);
      $("nodeAction").innerHTML = live.run_id ? `<a class="btn" href="${live.mode === "build" ? `/build?run=${esc(live.run_id)}` : `/runs/${esc(live.run_id)}#timeline`}">Watch the run</a>` : "";
    } else if (w) {
      $("nodeNow").textContent = `Nothing running. Your last ${MODE_LABEL[w.mode] === "Build" ? "build" : (MODE_LABEL[w.mode] || "run").toLowerCase()} is waiting for you.`;
      $("nodeDetail").textContent = cut(w.request, 90);
      $("nodeAction").innerHTML = `<a class="btn primary sign" href="/runs/${esc(w.run_id)}">Review and approve</a>`;
    } else {
      $("nodeNow").textContent = latest ? `Nothing running. Your last ${latest.mode === "build" ? "build" : (MODE_LABEL[latest.mode] || "run").toLowerCase()}: ${statusLabel(latest.status).toLowerCase()}.` : "Nothing running yet.";
      $("nodeDetail").textContent = latest && latest.ts ? `${day(latest.ts)} UTC` : "";
      $("nodeAction").innerHTML = latest ? `<a class="btn" href="/runs/${esc(latest.run_id)}">Open the run</a>` : "";
    }
    $("startBuild").classList.toggle("primary", !w);  // one primary per screen: the amber sign wins
    const n = live ? live.n : 0;
    $("nodeTrack").setAttribute("aria-valuemax", live ? Math.max(n, 1) : 0);
    $("nodeTrack").setAttribute("aria-valuenow", n);
    $("nodeTrack").firstElementChild.style.transform = `scaleX(${live ? Math.min(1, n / 40) : 0})`;
    $("pauseBtn").classList.toggle("hidden", !live);
  }

  function renderChecks(animate) {
    const body = $("ckBody"), f = view ? focusRun() : null;
    const rec = f && view.build && view.build.run_id === f.run_id ? view.build : f && view.ops && view.ops.run_id === f.run_id ? view.ops : null;
    const rows = liveRun ? checkRows : rec ? rec.checks || [] : [];
    $("ckRun").textContent = f ? f.run_id || "" : "";
    if (!rows.length) {
      $("ckCount").textContent = "";
      body.innerHTML = f && f.mode === "explore"
        ? `<div class="pad stack-s"><p>Questions have no checks.</p><p>Code runs the answer's evidence query again instead; the run page shows the result.</p></div>`
        : `<div class="pad stack-s"><p>No checks yet.</p><p>Checks land here once the builder has written the table.</p></div>`;
      return;
    }
    const passed = rows.filter((r) => r.passed).length;
    $("ckCount").textContent = `${passed} of ${rows.length} passed`;
    body.innerHTML = `<table class="tbl"><thead><tr><th scope="col">Check</th><th scope="col">Where</th><th scope="col">Result</th><th scope="col">Evidence</th></tr></thead><tbody>` +
      rows.map((r) => `<tr class="${animate && r.fresh ? "new" : ""}"><td class="measured">${esc(r.name)}</td><td class="nowrap">${esc(r.where)}</td><td>${r.passed ? "<span class=\"chip ok\">Passed</span>" : "<span class=\"chip bad\">Failed</span>"}</td><td class="measured">${esc(cut(r.details, 110))}</td></tr>`).join("") +
      "</tbody></table>";
    rows.forEach((r) => (r.fresh = false));
  }

  const lightFor = (ev) => {  // which card a live event belongs to
    if (liveRun.mode === "explore") return 6;
    if (liveRun.mode === "ops") return ev.type === "diagnosis" || ev.type === "critic" ? 4 : 3;
    if (ev.type === "checks") return ev.tier === "slow" ? 2 : 1;
    if (ev.type === "artifacts") return 5;
    if (ev.type === "stage" && ev.stage === "pipeline") return 2;
    return 1;
  };

  // While a build is live, cards 1, 2 and 5 describe it, not the last finished build.
  const liveCards = (ev) => {
    if (!liveRun || liveRun.mode !== "build") return;
    const L = liveRun.cards || (liveRun.cards = { sql: "", steps: ["on", "", ""], pipe: ["", "", "", ""], docs: null, rows: null, slowDone: false });
    if (ev && ev.type === "artifacts") {
      const a = ev.artifacts || {};
      L.sql = String(a.select_sql || "").split("\n").filter((l) => l.trim()).slice(0, 3).join("\n");
      L.docs = a.column_comments || {}; L.exps = (a.expectations || []).length;
      L.steps = ["done", "on", ""];
    }
    if (ev && ev.type === "checks" && ev.tier === "fast") L.steps = ["done", "done", "on"];
    if (ev && ev.type === "critic") L.steps = ["done", "done", ev.verdict === "approve" ? "done" : "on"];
    if (ev && ev.type === "stage" && ev.stage === "pipeline") L.pipe = ["done", "on", "", ""];
    if (ev && ev.type === "checks" && ev.tier === "slow") {
      const c = (ev.checks || []).find((x) => x.name === "pipeline_update_succeeds");
      const m = c && /rows written: \{[^}]*?:\s*(\d+)/.exec(c.details);
      L.rows = m ? m[1] : null; L.pipe = ["done", "done", "done", "done"]; L.slowDone = true;
    }
    const working = liveRun.status === "building";
    job(1, working ? "Working" : statusLabel(liveRun.status), working ? "cool" : (STATUS[liveRun.status] || [])[1],
      `${L.sql ? `<pre class="mini-code">${esc(L.sql)}</pre>` : "<p>The builder is reading the source tables.</p>"}${steps(["Generate", "Validate", "Refine"], L.steps)}`, `/build?run=${liveRun.run_id}`);
    job(2, L.slowDone ? "Ran in dev" : L.pipe[0] ? "Working" : "Waiting", L.slowDone ? "ok" : L.pipe[0] ? "cool" : "",
      `${pipe(L.pipe)}<p>${L.slowDone ? `Written, validated and run once in dev${L.rows ? `: <span class="measured">${esc(num(L.rows))}</span> rows` : ""}.` : "Runs once the warehouse checks pass."}</p>`, `/runs/${liveRun.run_id}`);
    const docs = Object.entries(L.docs || {});
    job(5, docs.length ? "Written" : "Not written yet", docs.length ? "ok" : "",
      docs.length ? `<dl class="cols">${docs.slice(0, 2).map(([c, t]) => `<dt>${esc(c)}</dt><dd>${esc(cut(t, 60))}</dd>`).join("")}</dl><p>${docs.length} column comments and ${L.exps} expectations, written with the SQL.</p>`
        : "<p>Written with the SQL.</p>", `/runs/${liveRun.run_id}#spec`);
  };

  function apply(ev, animate) {
    if (ev.type === "tool_result" || ev.type === "stream") return;
    liveRun.n = ev.i || liveRun.n + 1;
    if (ev.type === "run") liveRun.run_id = ev.run_id;
    const t = new Trail(document.createElement("ol"));
    const li = t.add(ev);
    if (li) { liveRun.title = li.querySelector(".text") ? li.querySelector(".text").textContent : ""; liveRun.detail = li.querySelector(".detail") ? li.querySelector(".detail").textContent : ""; }
    if (ev.type === "checks") (ev.checks || []).forEach((c) => checkRows.push({ ...c, where: ev.tier === "slow" ? "Dev pipeline" : ev.tier === "ops" ? "Ops checks" : "SQL warehouse", fresh: true }));
    if (ev.type === "done") { liveRun.status = ev.status; }
    liveCards(ev);
    document.querySelectorAll(".job.on").forEach((j) => j.classList.remove("on"));
    document.querySelectorAll(".rail i.on").forEach((r) => r.classList.remove("on"));
    if (animate && ev.type !== "done") {
      const n = lightFor(ev);
      $(`job${n}`).classList.add("on");
      const rail = document.querySelector(`[data-rail="${n}"]`);
      if (rail) rail.classList.add("on");
    }
    renderNode();
    if (ev.type === "checks") renderChecks(animate);
    if (["stage", "done", "error"].includes(ev.type)) milestone(ev);
  }

  const flush = () => { if (!canMove()) return; const q = queue; queue = []; q.forEach((ev, k) => apply(ev, k === q.length - 1)); };
  const onEvent = (ev) => { if (canMove()) apply(ev, true); else queue.push(ev); };

  $("pauseBtn").addEventListener("click", () => {
    paused = !paused;
    $("pauseBtn").textContent = paused ? "Resume" : "Pause";
    $("pauseBtn").setAttribute("aria-pressed", String(paused));
    if (!paused) flush();
  });
  document.addEventListener("visibilitychange", () => { hidden = document.hidden; if (!hidden) flush(); });
  if ("IntersectionObserver" in window) {
    new IntersectionObserver((es) => { offscreen = !es.some((e) => e.isIntersecting); if (!offscreen) flush(); }).observe($("hub"));
  }

  const startLive = (live) => {
    liveRun = { sid: live.sid, mode: live.mode, run_id: live.run_id, n: 0, status: "building" };
    checkRows.length = 0;
    liveCards(null);
    renderNode(); renderChecks(false);
    stream = openStream(`/api/streams/${encodeURIComponent(live.sid)}?after=0`, {
      onEvent,
      onEnd: () => {  // the run finished: show the finished frame, then the new results
        flush();
        document.querySelectorAll(".job.on, .rail i.on").forEach((j) => j.classList.remove("on"));
        setTimeout(() => { liveRun = null; load(); }, 2500);
      },
      onDrop: (reconnect) => {
        $("ckBody").innerHTML = `<div class="pad stack-s" role="alert"><span class="chip bad">Lost the live stream</span><p>The run keeps going on the server. Reconnect picks up after the last event shown.</p><button type="button" class="btn" data-reconnect>Reconnect</button></div>`;
        const btn = $("ckBody").querySelector("[data-reconnect]");
        if (reconnect) btn.addEventListener("click", () => { renderChecks(false); reconnect(); }); else btn.remove();
      },
    });
  };

  async function load() {
    try {
      view = await getJSON("/api/home");
    } catch (e) {
      $("nodeNow").textContent = whyFailed(e, "Couldn’t load the latest runs.");
      $("nodeChip").outerHTML = `<span id="nodeChip"><span class="chip bad">Offline</span></span>`;
      $("nodeAction").innerHTML = `<button type="button" class="btn" id="homeRetry">Try again</button>`;
      $("homeRetry").addEventListener("click", load);
      $("ckBody").innerHTML = errorBox("Couldn’t load checks", whyFailed(e, "The server didn’t answer. Nothing changed."));
      $("ckBody").querySelector("[data-retry]").addEventListener("click", load);
      return;
    }
    $("hub").dataset.state = "full";
    // A session with nothing yet gets the welcome panel: what the agent does, who it's for, three tasks to try.
    $("welcome").classList.toggle("hidden", Boolean(view.latest || view.build || view.ops || view.explore || view.live));
    renderCards();
    if (view.live && !view.live.done && !liveRun) startLive(view.live); else { renderNode(); renderChecks(false); }
  }
  load();
}
