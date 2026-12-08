// LedgerMesh guest demo (LM-051). No account: the page starts a guest session
// (a signed, HTTP-only cookie set by this app) and redeems as that guest.
// Talks only to this app's /api; every API value is written with textContent.
import { createPoller } from "./polling.js";
import {
  $,
  api,
  clearError,
  renderRewards,
  renderStatus,
  renderTimeline,
  showError,
  showNotice,
} from "./ui.js";

const MAX_QUANTITY = 5;
let endsAt = 0;

function show(...ids) {
  for (const id of ["starting", "account", "mode", "catalog", "history"]) {
    $(id).hidden = !ids.includes(id);
  }
}

function sessionEnded() {
  poller.stop();
  $("progress").hidden = true;
  show("starting");
  $("starting-text").textContent = "Your demo session has ended.";
  $("start").hidden = false;
}

// A 401 from any demo call means the session expired or was ended.
async function demoApi(path, options) {
  try {
    return await api(path, options);
  } catch (error) {
    if (error.status === 401) sessionEnded();
    throw error;
  }
}

function renderSession(session) {
  $("balance").textContent = session.wallet.available_points.toLocaleString();
  $("redemptions-left").textContent = String(session.redemptions_left);
  endsAt = Date.now() + session.expires_in_seconds * 1000;
  renderExpiry();
  renderMine(session.transactions);
}

function renderExpiry() {
  const minutes = Math.max(0, Math.ceil((endsAt - Date.now()) / 60000));
  $("expires").textContent = minutes === 1 ? "1 minute" : `${minutes} minutes`;
}

function renderMine(transactions) {
  const list = $("mine");
  list.replaceChildren();
  $("history").hidden = transactions.length === 0;
  for (const transactionId of [...transactions].reverse()) {
    const item = document.createElement("li");
    const link = document.createElement("button");
    link.type = "button";
    link.className = "link";
    link.textContent = transactionId;
    link.setAttribute("aria-label", `Show redemption ${transactionId}`);
    link.addEventListener("click", () => track(transactionId));
    item.append(link);
    list.append(item);
  }
}

async function refreshSession() {
  try {
    renderSession(await demoApi("/api/guest-sessions/current"));
  } catch (error) {
    if (error.status !== 401) showError(error.message);
  }
}

// Large seeded inventories read better as "In stock" than as a raw count.
// A sold out reward keeps its Redeem button: redeeming it is the demo's
// failure case (2PC aborts, a Saga refunds the points).
function formatStock(body) {
  for (const row of body.rows) {
    const stockCell = row.cells[2];
    if (row.cells.length < 5 || !stockCell) continue;
    const stock = Number(stockCell.textContent);
    if (!Number.isFinite(stock)) continue;
    if (stock === 0) {
      stockCell.textContent = "Sold out";
      stockCell.className = "sold-out";
      continue;
    }
    stockCell.textContent = stock > 9999 ? "In stock" : stock.toLocaleString();
  }
}

async function loadRewards() {
  try {
    renderRewards($("rewards"), await api("/api/rewards"), redeem, MAX_QUANTITY);
    formatStock($("rewards"));
  } catch (error) {
    showError(error.message);
  }
}

async function redeem(reward, quantity, button) {
  clearError();
  if (!Number.isInteger(quantity) || quantity < 1 || quantity > MAX_QUANTITY) {
    showError(`Quantity must be a whole number from 1 to ${MAX_QUANTITY}.`);
    return;
  }
  const mode = document.querySelector('input[name="mode"]:checked').value;
  button.disabled = true;
  try {
    const created = await demoApi("/api/demo/redemptions", {
      method: "POST",
      // One key per click: a retried request is not a second redemption.
      headers: { "Idempotency-Key": crypto.randomUUID() },
      body: JSON.stringify({ reward_id: reward.reward_id, quantity, coordination_mode: mode }),
    });
    track(created.transaction_id);
    refreshSession();
  } catch (error) {
    if (error.status !== 401) showError(error.message);
  } finally {
    button.disabled = false;
  }
}

// Follows the redemption until it reaches a final state (see polling.js).
const poller = createPoller({
  fetchStatus: (transactionId) => demoApi(`/api/demo/redemptions/${transactionId}`),
  onResult: ({ redemption, timeline }) => {
    renderStatus(redemption);
    renderTimeline(timeline);
    clearError();
  },
  onError: (error) => {
    if (error.status !== 401) showError(`${error.message} Still trying.`);
  },
  onContinue: (decision) => {
    showNotice(decision.notice);
    $("check-now").hidden = false;
  },
  onFinish: () => {
    showNotice(null);
    $("check-now").hidden = true;
    refreshSession();
    loadRewards();
  },
  onBusy: (busy) => {
    $("check-now").disabled = busy;
  },
});

function track(transactionId) {
  $("progress").hidden = false;
  $("status").textContent = "…";
  $("status").className = "status";
  $("mode-label").textContent = "";
  $("transaction").textContent = transactionId;
  $("timeline").replaceChildren();
  showNotice(null);
  poller.track(transactionId);
}

async function startDemo() {
  clearError();
  $("start").hidden = true;
  $("starting-text").textContent = "Starting your guest demo…";
  show("starting");
  try {
    renderSession(await api("/api/guest-sessions", { method: "POST" }));
    enterDemo();
  } catch (error) {
    $("starting-text").textContent = "The demo could not be started.";
    $("start").hidden = false;
    showError(error.message);
  }
}

function enterDemo() {
  show("account", "mode", "catalog", "history");
  $("history").hidden = $("mine").children.length === 0;
  loadRewards();
}

// Resume this browser's demo if it has one; otherwise start a new one.
async function resumeOrStart() {
  try {
    renderSession(await api("/api/guest-sessions/current"));
    enterDemo();
  } catch (error) {
    if (error.status === 401) {
      await startDemo();
    } else {
      $("starting-text").textContent = "The demo could not be loaded.";
      $("start").hidden = false;
      showError(error.message);
    }
  }
}

$("start").addEventListener("click", startDemo);
$("check-now").addEventListener("click", () => poller.checkNow());
$("end").addEventListener("click", async () => {
  poller.stop();
  await api("/api/guest-sessions/current", { method: "DELETE" }).catch(() => {});
  window.location.assign("/");
});
setInterval(renderExpiry, 30000);
resumeOrStart();
