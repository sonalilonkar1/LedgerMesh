// LedgerMesh failure scenario lab (LM-058). Anyone can watch runs; starting
// one needs the lab access code. Talks only to this app's /api, and every
// value from the API is written with textContent, never as HTML.
import {
  accessState,
  boundsText,
  invariantBadge,
  isRunFinished,
  nextPollDelay,
  runBadge,
  shortId,
  statusKind,
} from "./lab-view.js";
import { $, MODES, api, clearError, showError } from "./ui.js";

let overview = null;
let currentRunId = null;
let pollTimer = null;
let failures = 0;

function el(tag, text, className) {
  const node = document.createElement(tag);
  if (text !== undefined && text !== null) node.textContent = String(text);
  if (className) node.className = className;
  return node;
}

function pill(badge) {
  return el("span", badge.text, `status ${badge.kind}`);
}

// ---- access ---------------------------------------------------------------------

function renderAccess() {
  const state = accessState(overview);
  $("access-locked").hidden = state !== "locked";
  $("access-unlocked").hidden = state !== "unlocked" || !overview.code_required;
  $("access-disabled").hidden = state !== "disabled";
  $("access").hidden = state === "unlocked" && !overview.code_required;
}

async function unlock(event) {
  event.preventDefault();
  clearError();
  const input = $("code");
  try {
    await api("/api/lab/access", { method: "POST", body: JSON.stringify({ code: input.value }) });
    input.value = "";
    await load();
  } catch (error) {
    showError(error.message);
  }
}

async function lock() {
  await api("/api/lab/access", { method: "DELETE" }).catch(() => {});
  await load();
}

// ---- scenarios ------------------------------------------------------------------

function renderScenarios() {
  const list = $("scenarios");
  list.replaceChildren();
  const canStart = accessState(overview) === "unlocked";
  const busy = Boolean(overview.active_run_id);
  for (const scenario of overview.scenarios) {
    const item = el("li", undefined, "scenario");
    const head = el("div", undefined, "scenario-head");
    head.append(el("h3", scenario.title), el("span", MODES[scenario.coordination_mode], "muted"));
    const fault = el("p");
    fault.append(el("strong", "Fault: "), scenario.fault);
    const expected = el("p");
    expected.append(el("strong", "Expected: "), scenario.expected);
    const button = el("button", "Run scenario");
    button.type = "button";
    button.disabled = !canStart || busy;
    button.setAttribute("aria-label", `Run ${scenario.title}`);
    button.addEventListener("click", () => start(scenario.id, button));
    const foot = el("div", undefined, "scenario-foot");
    foot.append(el("span", boundsText(scenario), "muted"), button);
    item.append(head, el("p", scenario.description, "muted"), fault, expected, foot);
    list.append(item);
  }
  $("busy").hidden = !busy;
}

async function start(scenarioId, button) {
  clearError();
  button.disabled = true;
  try {
    const run = await api("/api/lab/runs", {
      method: "POST",
      body: JSON.stringify({ scenario_id: scenarioId }),
    });
    follow(run.run_id, run);
  } catch (error) {
    showError(error.message);
    button.disabled = false;
  }
}

// ---- one run ----------------------------------------------------------------------

function follow(runId, first) {
  currentRunId = runId;
  failures = 0;
  clearTimeout(pollTimer);
  history.replaceState(null, "", `/lab?run=${encodeURIComponent(runId)}`);
  if (first) renderRun(first);
  poll();
}

async function poll() {
  const runId = currentRunId;
  let run = null;
  try {
    run = await api(`/api/lab/runs/${encodeURIComponent(runId)}`);
    failures = 0;
    $("run-notice").hidden = true;
  } catch (error) {
    failures += 1;
    $("run-notice").textContent =
      error.status === 404
        ? "This run is no longer kept by the lab."
        : `Could not refresh (${error.message}). Retrying…`;
    $("run-notice").hidden = false;
    if (error.status === 404) return;
  }
  if (runId !== currentRunId) return;
  if (run) renderRun(run);
  if (run && isRunFinished(run.state)) {
    await refreshOverview();
    await loadRecent();
    return;
  }
  pollTimer = setTimeout(poll, nextPollDelay(failures));
}

function renderRun(run) {
  $("run").hidden = false;
  $("run-empty").hidden = true;
  $("run-title").textContent = run.scenario.title;
  $("run-state").replaceChildren(pill(runBadge(run.state)));
  $("run-id").textContent = run.run_id;
  $("run-mode").textContent = MODES[run.coordination_mode] || run.coordination_mode;
  $("run-started").textContent = new Date(run.started_at).toLocaleTimeString();
  $("run-elapsed").textContent = `${run.elapsed_seconds} s`;
  $("run-phase").textContent = isRunFinished(run.state) ? "finished" : run.phase;
  $("run-summary").textContent = run.summary || "";
  $("run-summary").hidden = !run.summary;
  renderFault(run.fault);
  renderChecks(run.checks);
  renderInvariants(run.invariants);
  renderTransactions(run.transactions);
  renderSteps(run.steps);
}

const FAULT_LABELS = {
  kind: "Fault",
  topic: "Topic",
  lab_user: "Lab wallet",
  old_leader: "Old leader",
  old_token: "Old fencing token",
  new_leader: "New leader",
  new_token: "New fencing token",
  hold_seconds: "Held out for (s)",
  requests: "Requests",
  concurrency: "At once",
  reward: "Reward",
  points_each: "Points each",
  starting_points: "Starting balance",
};

function faultValue(key, value) {
  if (key === "outcomes") {
    return Object.entries(value)
      .map(([status, count]) => `${count} ${status}`)
      .join(", ");
  }
  if (key === "original") {
    const items = Array.isArray(value) ? value : [value];
    return items.map((m) => `${m.event_type || "message"} @ offset ${m.offset}`).join("; ");
  }
  if (key === "copies") {
    return value.map((c) => `copy of offset ${c.copy_of_offset} → offset ${c.offset}`).join("; ");
  }
  if (key === "stale_probe") return `token ${value.token} → HTTP ${value.status} ${value.title}`;
  return typeof value === "object" ? JSON.stringify(value) : String(value);
}

const FAULT_EXTRA = { outcomes: "Outcomes", original: "Captured", copies: "Replayed", stale_probe: "Old token sent to Wallet" };

function renderFault(fault) {
  const list = $("run-fault");
  list.replaceChildren();
  for (const [key, value] of Object.entries(fault || {})) {
    const label = FAULT_LABELS[key] || FAULT_EXTRA[key];
    if (!label) continue;
    const row = el("div");
    row.append(el("dt", label), el("dd", faultValue(key, value)));
    list.append(row);
  }
  $("run-fault-empty").hidden = list.children.length > 0;
}

function renderChecks(checks) {
  const list = $("run-checks");
  list.replaceChildren();
  for (const check of checks) {
    const item = el("li", undefined, check.passed ? "success" : "failure");
    item.append(el("strong", `${check.passed ? "✓" : "✗"} ${check.name}`), el("span", check.detail, "muted"));
    list.append(item);
  }
  $("run-checks-empty").hidden = checks.length > 0;
}

function renderInvariants(invariants) {
  $("run-invariants").replaceChildren(pill(invariantBadge(invariants)));
  const detail = $("run-invariants-detail");
  detail.replaceChildren();
  if (invariants && invariants.violations) {
    for (const [name, count] of Object.entries(invariants.violations)) {
      detail.append(el("span", `${name}: ${count}`, count ? "bad" : "muted"));
    }
  }
  const started = invariants?.check_started_at;
  $("run-invariants-time").textContent = started
    ? `Check started ${new Date(started).toLocaleTimeString()}` +
      (invariants.checked_at ? `, finished ${new Date(invariants.checked_at).toLocaleTimeString()}` : "")
    : "";
}

function renderTransactions(transactions) {
  const body = $("run-transactions");
  body.replaceChildren();
  for (const tx of transactions) {
    const row = el("tr");
    const status = el("td");
    status.append(el("span", tx.status || "…", `status ${statusKind(tx.status)}`));
    const id = el("td");
    const code = el("code", shortId(tx.transaction_id));
    code.title = tx.transaction_id;
    id.append(code);
    const trace = el("td");
    if (tx.trace_url) {
      const link = el("a", shortId(tx.trace_id));
      link.href = tx.trace_url;
      link.target = "_blank";
      link.rel = "noopener";
      trace.append(link);
    } else {
      const code = el("code", shortId(tx.trace_id));
      code.title = `Trace ${tx.trace_id || "unknown"} (no trace viewer on this site)`;
      trace.append(code);
    }
    const correlation = el("td");
    const corr = el("code", shortId(tx.correlation_id));
    corr.title = tx.correlation_id || "";
    correlation.append(corr);
    row.append(el("td", tx.label || ""), id, status, el("td", tx.accepted_by || ""), correlation, trace);
    body.append(row);
  }
  $("run-transactions-panel").hidden = transactions.length === 0;
}

function renderSteps(steps) {
  const list = $("run-steps");
  list.replaceChildren();
  for (const step of steps) {
    const item = el("li");
    const when = el("time", new Date(step.at).toLocaleTimeString());
    when.dateTime = step.at;
    item.append(when, " ", el("strong", step.message));
    list.append(item);
  }
}

// ---- recent runs ------------------------------------------------------------------

async function loadRecent() {
  const body = await api("/api/lab/runs").catch(() => ({ runs: [] }));
  const list = $("recent");
  list.replaceChildren();
  for (const run of body.runs) {
    const item = el("li");
    const button = el("button", `${run.scenario.title} · ${new Date(run.started_at).toLocaleTimeString()}`, "link");
    button.type = "button";
    button.addEventListener("click", () => follow(run.run_id));
    item.append(pill(runBadge(run.state)), " ", button);
    list.append(item);
  }
  $("recent-panel").hidden = body.runs.length === 0;
}

// ---- page -------------------------------------------------------------------------

async function refreshOverview() {
  overview = await api("/api/lab");
  renderAccess();
  renderScenarios();
}

async function load() {
  clearError();
  try {
    await refreshOverview();
    $("lab").hidden = false;
  } catch (error) {
    $("lab").hidden = true;
    showError(error.message);
    return;
  }
  await loadRecent();
  const requested = new URLSearchParams(location.search).get("run") || overview.active_run_id;
  if (requested && requested !== currentRunId) follow(requested);
}

$("access-locked").addEventListener("submit", unlock);
$("lock").addEventListener("click", lock);
load();
