// Lakehouse Agent front end: plain JS. One timeline renderer for live runs (SSE) and replays (stored events).
const $ = (id) => document.getElementById(id);
const esc = (s) => String(s ?? "").replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]));
const pass = () => ($("passcode") ? $("passcode").value : "");

function item(cls, html) {
  const div = document.createElement("div");
  div.className = "ev " + cls;
  div.innerHTML = html;
  $("timeline").appendChild(div);
  div.scrollIntoView({ block: "nearest" });
  return div;
}

function renderEvent(ev) {
  const r = ev.round ? `<span class="round">round ${ev.round}</span>` : "";
  switch (ev.type) {
    case "stage": return item("stage", `${r}<strong>${esc(ev.text)}</strong>`);
    case "tool_call": return item("tool", `${r}<code>${esc(ev.tool)}</code> <span class="muted">${esc(ev.args).slice(0, 220)}</span>`);
    case "tool_result": return null; // shown in the stored record only
    case "repair": return item("warn", `${r}Reply was not valid JSON, asked once to repair: ${esc(ev.error).slice(0, 200)}`);
    case "spec": return item("stage", `Spec extracted${ev.problems?.length ? ` with problems: ${esc(ev.problems.join("; "))}` : ""}`);
    case "artifacts": {
      const a = ev.artifacts;
      return item("artifacts", `${r}<details><summary>Builder output: <code>${esc(a.output_name)}</code></summary>
        <pre>WITH src AS (\n${esc(a.source_cte)}\n)\n${esc(a.select_sql)}</pre>
        ${a.notes ? `<p class="muted">Notes: ${esc(a.notes)}</p>` : ""}</details>`);
    }
    case "checks": {
      const rows = ev.checks.map((c) => `<li class="${c.passed ? "pass" : "fail"}">${c.passed ? "✓" : "✗"} <code>${esc(c.name)}</code> ${esc(c.details).slice(0, 260)}</li>`).join("");
      const nFail = ev.checks.filter((c) => !c.passed).length;
      return item(nFail ? "checks bad" : "checks", `${r}<strong>${ev.tier === "slow" ? "Pipeline" : "Checker"}: ${nFail ? nFail + " failed" : "all " + ev.checks.length + " passed"}</strong><ul>${rows}</ul>`);
    }
    case "critic": {
      const issues = (ev.issues || []).map((i) => `<li class="sev-${i.severity}"><b>${esc(i.severity)}</b> ${esc(i.location)}: ${esc(i.issue)}${i.suggested_fix ? ` <span class="muted">→ ${esc(i.suggested_fix)}</span>` : ""}</li>`).join("");
      return item(ev.verdict === "approve" ? "critic" : "critic bad", `${r}<strong>Critic: ${esc(ev.verdict)}</strong> ${esc(ev.summary)}<ul>${issues}</ul>`);
    }
    case "done": {
      const s = ev.summary || {};
      const u = s.usage || {};
      const cost = u.dollars == null ? "cost n/a" : "$" + u.dollars;
      const res = s.result || {};
      let body = `<strong>${esc(ev.status)}</strong>${ev.reason ? " — " + esc(ev.reason) : ""} · ${s.rounds ?? ""} round(s) · ${(u.total_tokens || 0).toLocaleString()} tokens · ${cost} · ${s.seconds ?? ""}s`;
      if (res.answer) body += `<p class="answer">${esc(res.answer.answer)}</p><p class="${res.verified ? "pass" : "fail"}">${esc(res.details)}</p><details><summary>Evidence SQL</summary><pre>${esc(res.answer.evidence_sql)}</pre></details>${res.answer.caveats ? `<p class="muted">${esc(res.answer.caveats)}</p>` : ""}`;
      if (res.diagnosis) body += diagnosisHtml(res.diagnosis, res.patch_diff, res.verified_in_dev);
      if (res.trace_url) body += ` · <a href="${esc(res.trace_url)}" target="_blank">MLflow trace</a>`;
      return item("done", body);
    }
    case "run": return item("stage", `Run <a href="/runs/${esc(ev.run_id)}">${esc(ev.run_id)}</a> started`);
    case "diagnosis": return item("diagnosis", `${r}${diagnosisHtml(ev.diagnosis, ev.diff)}${ev.notes ? `<p class="muted">Notes: ${esc(ev.notes)}</p>` : ""}`);
    case "warn": return item("warn", `${r}${esc(ev.text)}`);
    case "error": return item("checks bad", `Error: ${esc(ev.message)}`);
    default: return null;
  }
}

function stream(url, onEnd) {
  const es = new EventSource(url);
  es.onmessage = (m) => {
    const ev = JSON.parse(m.data);
    if (ev.type === "end") { es.close(); onEnd && onEnd(); return; }
    renderEvent(ev);
  };
  es.onerror = () => { es.close(); item("warn", "Connection closed."); onEnd && onEnd(); };
}

async function api(path, body) {
  const r = await fetch(path, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) });
  const data = await r.json().catch(() => ({}));
  if (!r.ok) throw new Error(data.detail || r.statusText);
  return data;
}

// ---------------------------------------------------------------------------------------------- pages
function initBuild() {
  let runId = null;
  $("specBtn").onclick = async () => {
    $("specBtn").disabled = true; $("specBtn").textContent = "Extracting… (about 30 s)";
    try {
      const d = await api("/api/spec", { request: $("req").value, passcode: pass() });
      runId = d.run_id;
      $("specJson").value = JSON.stringify(d.spec, null, 2);
      $("problems").innerHTML = d.problems.length ? `<p class="fail">Problems: ${esc(d.problems.join("; "))}</p>` : "";
      $("specPanel").classList.remove("hidden");
    } catch (e) { alertBox(e.message); }
    $("specBtn").disabled = false; $("specBtn").textContent = "1 · Extract spec";
  };
  $("buildBtn").onclick = async () => {
    let spec;
    try { spec = JSON.parse($("specJson").value); } catch (e) { return alertBox("Spec is not valid JSON: " + e.message); }
    $("buildBtn").disabled = true;
    try {
      await api(`/api/runs/${runId}/confirm`, { spec, passcode: pass() });
      $("runPanel").classList.remove("hidden");
      $("runLink").textContent = runId; $("runLink").href = `/runs/${runId}`;
      $("timeline").innerHTML = "";
      const { ticket } = await api("/api/stream-ticket", { purpose: `build:${runId}`, passcode: pass() });
      stream(`/api/runs/${runId}/build?ticket=${encodeURIComponent(ticket)}&critic=${$("critic").checked}`,
        () => item("stage", `Open the <a href="/runs/${runId}">run page</a> to approve or reject.`));
    } catch (e) { alertBox(e.message); $("buildBtn").disabled = false; }
  };
}

function initExplore() {
  $("askBtn").onclick = async () => {
    $("runPanel").classList.remove("hidden"); $("timeline").innerHTML = "";
    try {
      const { ticket } = await api("/api/stream-ticket", { purpose: "explore", passcode: pass() });
      stream(`/api/explore?q=${encodeURIComponent($("q").value)}&ticket=${encodeURIComponent(ticket)}`);
    } catch (e) { alertBox(e.message); }
  };
}

async function initHistory() {
  const runs = await (await fetch("/api/runs")).json();
  $("runs").innerHTML = runs.map((r) => {
    const u = r.usage || {};
    return `<tr><td>${esc((r.ts || "").slice(0, 16).replace("T", " "))}</td><td>${esc(r.mode)}</td>
      <td><span class="status s-${esc(r.status)}">${esc(r.status)}</span></td>
      <td><a href="/runs/${esc(r.run_id)}">${esc(r.request).slice(0, 90)}</a></td><td>${r.rounds ?? ""}</td>
      <td>${(u.total_tokens || 0).toLocaleString()}</td><td>${u.dollars == null ? "n/a" : "$" + u.dollars}</td>
      <td>${r.seconds ?? ""}s</td><td>${r.trace_url ? `<a href="${esc(r.trace_url)}" target="_blank">trace</a>` : ""}</td></tr>`;
  }).join("");
}

async function initRun(runId) {
  const d = await (await fetch(`/api/runs/${runId}`)).json();
  const s = d.summary || {};
  const u = s.usage || {};
  $("runHead").innerHTML = `<p><b>Status:</b> <span class="status s-${esc(d.status)}">${esc(d.status)}</span> · ${esc(d.mode)} ·
    ${s.rounds ?? 0} round(s) · ${(u.total_tokens || 0).toLocaleString()} tokens · ${u.dollars == null ? "cost n/a" : "$" + u.dollars}
    ${s.result?.trace_url ? ` · <a href="${esc(s.result.trace_url)}" target="_blank">MLflow trace</a>` : ""}</p>
    <p><b>Request (verbatim):</b> ${esc(s.request)}</p>
    ${s.spec ? `<details><summary>Confirmed spec</summary><pre>${esc(JSON.stringify(s.spec, null, 2))}</pre></details>` : ""}
    ${s.result?.ops_decision ? `<p class="pass">${esc(s.result.ops_decision.resolution)}</p>` : ""}
    ${d.mode === "ops" && s.result?.diagnosis && d.status !== "awaiting_approval" ? diagnosisHtml(s.result.diagnosis, s.result.patch_diff, s.result.verified_in_dev) : ""}
    ${s.result?.promotion ? `<p class="pass">Promoted: <code>${esc(s.result.promotion.table)}</code> (${esc(s.result.promotion.rows)} rows)</p>` : ""}
    ${d.decision ? `<p>Decision: <b>${esc(d.decision.decision)}</b> by ${esc(d.decision.approver)} at ${esc(d.decision.ts)}</p>` : ""}`;
  const show = () => { $("timeline").innerHTML = ""; d.events.forEach(renderEvent); };
  show();
  $("replayBtn").onclick = async () => {
    $("timeline").innerHTML = "";
    for (const ev of d.events) { renderEvent(ev); await new Promise((r) => setTimeout(r, 120)); }
  };
  if (d.status === "awaiting_approval" && d.mode === "ops") {
    $("decision").classList.remove("hidden");
    initOpsDecision(runId, d);
  } else if (d.status === "awaiting_approval") {
    $("decision").classList.remove("hidden");
    $("approvalView").innerHTML = d.artifact_hash ? `
      <p><b>Fingerprint:</b> <code>${esc(d.artifact_hash.slice(0, 16))}…</code></p>
      <details open><summary>Prod pipeline file that will be written</summary><pre>${esc(d.rendered_prod_file)}</pre></details>
      <details><summary>Expectations, documentation and tags</summary><pre>${esc(JSON.stringify({
        expectations: d.expectations, table_comment: d.table_comment, column_comments: d.column_comments, tags: d.tags }, null, 2))}</pre></details>`
      : `<p class="fail">This run has no artifact fingerprint (built before approvals were bound); it cannot be approved. Rebuild it.</p>`;
    const decide = async (what) => {
      $("approveBtn").disabled = $("rejectBtn").disabled = true;
      $("decisionOut").innerHTML = what === "approve" ? "<p>Promoting through the prod pipeline (1-3 min)…</p>" : "";
      try {
        const out = await api(`/api/runs/${runId}/${what}`, { passcode: pass(), approver: $("approver").value,
          artifact_hash: d.artifact_hash || "" });
        $("decisionOut").innerHTML = `<pre>${esc(JSON.stringify(out, null, 2))}</pre>`;
      } catch (e) { $("decisionOut").innerHTML = `<p class="fail">${esc(e.message)}</p>`; $("approveBtn").disabled = $("rejectBtn").disabled = false; }
    };
    $("approveBtn").onclick = () => decide("approve");
    $("rejectBtn").onclick = () => decide("reject");
  }
  if (d.status === "promoted" || d.status === "promote_failed") {
    $("rollbackPanel").classList.remove("hidden");
    $("rollbackBtn").onclick = async () => {
      $("rollbackBtn").disabled = true;
      $("rollbackOut").innerHTML = "<p>Rolling back (1-3 min)…</p>";
      try {
        const out = await api(`/api/runs/${runId}/rollback`, { passcode: $("rbPasscode").value });
        $("rollbackOut").innerHTML = `<pre>${esc(JSON.stringify(out, null, 2))}</pre>`;
      } catch (e) { $("rollbackOut").innerHTML = `<p class="fail">${esc(e.message)}</p>`; $("rollbackBtn").disabled = false; }
    };
  }
}

// ---------------------------------------------------------------------------------------------- ops
function diagnosisHtml(d, diff, verified) {
  if (!d) return "";
  const v = verified === undefined ? "" : `<p class="${verified ? "pass" : "muted"}">${verified ? "Fix applied and verified in the dev pipeline." : "Fix not applied (pipeline check off): guarded and reviewed only."}</p>`;
  return `<div class="diag"><p><b>Diagnosis:</b> <span class="diag-cat">${esc(d.category)}</span>${d.affected_column ? ` on <code>${esc(d.affected_column)}</code>` : ""}</p>
    <p><b>Evidence:</b> ${esc(d.evidence)}</p><p><b>Root cause:</b> ${esc(d.root_cause)}</p><p><b>Fix:</b> ${esc(d.fix_summary)}</p>${v}
    ${diff ? `<details><summary>Patch to the dev silver file</summary><pre>${esc(diff)}</pre></details>` : ""}</div>`;
}

async function loadOpsStatus() {
  try {
    const s = await (await fetch("/api/ops/status")).json();
    const faults = (s.faults || []).map((f) => `<li><code>${esc(f.fault_type)}</code> · ${esc((f.file || "").split("/").pop())} · ${esc((f.ts || "").slice(0, 16).replace("T", " "))}</li>`).join("");
    const d = s.dev || {};
    const ups = (d.updates || []).map((u) => `<li>${esc(u.update_id)}: <b>${esc(u.state)}</b> ${esc((u.created || "").toString().slice(0, 19))}</li>`).join("");
    $("opsStatus").innerHTML = `<p><b>Active faults:</b> ${faults ? `</p><ul>${faults}</ul>` : "none</p>"}
      ${s.faults_error ? `<p class="fail">${esc(s.faults_error)}</p>` : ""}
      <p><b>Dev pipeline:</b> ${esc(d.state || d.error || "?")}</p>${ups ? `<ul>${ups}</ul>` : ""}
      ${d.last_error ? `<p class="fail">Last error: ${esc(d.last_error).slice(0, 400)}</p>` : ""}`;
  } catch (e) { $("opsStatus").innerHTML = `<p class="fail">${esc(e.message)}</p>`; }
}

function initOps() {
  loadOpsStatus();
  $("refreshBtn").onclick = loadOpsStatus;
  const write = async (btn, path, body, busyText) => {
    btn.disabled = true;
    $("opsOut").innerHTML = `<p>${busyText}</p>`;
    try {
      const out = await api(path, { ...body, passcode: $("opsPasscode").value });
      $("opsOut").innerHTML = `<pre>${esc(JSON.stringify(out, null, 2))}</pre>`;
    } catch (e) { $("opsOut").innerHTML = `<p class="fail">${esc(e.message)}</p>`; }
    btn.disabled = false;
    loadOpsStatus();
  };
  $("injectBtn").onclick = () => write($("injectBtn"), "/api/ops/inject", { fault_type: $("faultType").value },
    "Injecting (reads a source file, uploads the damaged copy, starts a dev update)…");
  $("resetBtn").onclick = () => {
    if (!confirm("Remove every injected file and fully refresh the dev pipeline (billable, several minutes)?")) return;
    write($("resetBtn"), "/api/ops/reset", {}, "Resetting dev data…");
  };
  $("investigateBtn").onclick = async () => {
    $("investigateBtn").disabled = true;
    $("runPanel").classList.remove("hidden"); $("timeline").innerHTML = ""; $("runLink").textContent = "";
    try {
      const { ticket } = await api("/api/stream-ticket", { purpose: "ops", passcode: pass() });
      const url = `/api/ops/run?ticket=${encodeURIComponent(ticket)}&critic=${$("critic").checked}&request=${encodeURIComponent($("opsReq").value)}`;
      const es = new EventSource(url);
      let runId = null;
      es.onmessage = (m) => {
        const ev = JSON.parse(m.data);
        if (ev.type === "run") { runId = ev.run_id; $("runLink").textContent = runId; $("runLink").href = `/runs/${runId}`; }
        if (ev.type === "end") {
          es.close(); $("investigateBtn").disabled = false; loadOpsStatus();
          if (runId) item("stage", `Open the <a href="/runs/${esc(runId)}">run page</a> to approve or reject.`);
          return;
        }
        renderEvent(ev);
      };
      es.onerror = () => { es.close(); item("warn", "Connection closed."); $("investigateBtn").disabled = false; };
    } catch (e) { alertBox(e.message); $("investigateBtn").disabled = false; }
  };
}

// Run page, ops runs: the decision resolves the incident in dev; nothing is promoted.
function initOpsDecision(runId, d) {
  const res = (d.summary || {}).result || {};
  const intro = $("decision").querySelector("p.muted");
  if (intro) intro.textContent = "Approving records your decision and remembers this incident for future investigations. " +
    "Nothing is written to prod: the fault was injected into dev data and the fix already runs in dev. " +
    "Your approval is bound to the fingerprint of the diagnosis and patch below.";
  $("approveBtn").textContent = "Approve (resolve in dev)";
  $("approvalView").innerHTML = d.artifact_hash ? `<p><b>Fingerprint:</b> <code>${esc(d.artifact_hash.slice(0, 16))}…</code></p>
    ${diagnosisHtml(res.diagnosis, res.patch_diff, res.verified_in_dev)}
    ${res.patch ? `<details><summary>Full patched dev silver file</summary><pre>${esc(res.patch)}</pre></details>` : ""}`
    : `<p class="fail">This run has no fingerprint; it cannot be approved.</p>`;
  const decide = async (what) => {
    $("approveBtn").disabled = $("rejectBtn").disabled = true;
    try {
      const out = await api(`/api/ops/runs/${runId}/${what}`, { passcode: pass(), approver: $("approver").value,
        artifact_hash: d.artifact_hash || "" });
      $("decisionOut").innerHTML = `<pre>${esc(JSON.stringify(out, null, 2))}</pre>`;
    } catch (e) { $("decisionOut").innerHTML = `<p class="fail">${esc(e.message)}</p>`; $("approveBtn").disabled = $("rejectBtn").disabled = false; }
  };
  $("approveBtn").onclick = () => decide("approve");
  $("rejectBtn").onclick = () => decide("reject");
}

function alertBox(msg) { item("checks bad", esc(msg)); $("runPanel")?.classList.remove("hidden"); }
