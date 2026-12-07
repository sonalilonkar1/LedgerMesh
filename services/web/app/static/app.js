// LedgerMesh console (LM-011): redeem as one of the seeded users. Talks only
// to this app's /api. The public guest demo is demo.js (LM-051).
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

async function loadWallet() {
  try {
    const wallet = await api(`/api/users/${encodeURIComponent($("user").value)}/wallet`);
    $("balance").textContent = wallet.available_points.toLocaleString();
  } catch (error) {
    $("balance").textContent = "—";
    showError(error.message);
  }
}

async function loadRewards() {
  try {
    renderRewards($("rewards"), await api("/api/rewards"), redeem);
  } catch (error) {
    showError(error.message);
  }
}

async function redeem(reward, quantity, button) {
  clearError();
  if (!Number.isInteger(quantity) || quantity < 1) {
    showError("Quantity must be a whole number of at least 1.");
    return;
  }
  const mode = document.querySelector('input[name="mode"]:checked').value;
  button.disabled = true;
  try {
    const created = await api("/api/redemptions", {
      method: "POST",
      // One key per click: a retried request is not a second redemption.
      headers: { "Idempotency-Key": crypto.randomUUID() },
      body: JSON.stringify({
        user_id: $("user").value,
        reward_id: reward.reward_id,
        quantity,
        coordination_mode: mode,
      }),
    });
    track(created.transaction_id);
  } catch (error) {
    showError(error.message);
  } finally {
    button.disabled = false;
  }
}

// Follows the redemption until it reaches a final state; it never silently
// stops. After a few minutes it slows down and says it is still processing.
// One loop only: "Check now" is disabled while a check is running.
const poller = createPoller({
  fetchStatus: (transactionId) => api(`/api/redemptions/${transactionId}`),
  onResult: ({ redemption, timeline }) => {
    renderStatus(redemption);
    renderTimeline(timeline);
    clearError();
  },
  onError: (error) => showError(`${error.message} Still trying.`),
  onContinue: (decision) => {
    showNotice(decision.notice);
    $("check-now").hidden = false;
  },
  onFinish: () => {
    showNotice(null);
    $("check-now").hidden = true;
    loadWallet();
    loadRewards();
  },
  onBusy: (busy) => {
    $("check-now").disabled = busy;
  },
});

function track(transactionId) {
  $("progress").hidden = false;
  showNotice(null);
  poller.track(transactionId);
}

$("check-now").addEventListener("click", () => poller.checkNow());

$("user").addEventListener("change", () => {
  clearError();
  loadWallet();
});
loadWallet();
loadRewards();
