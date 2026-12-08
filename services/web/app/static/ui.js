// Helpers shared by the console (LM-011) and the guest demo (LM-051).
// Every value from the API is written with textContent, never as HTML.
import { outcome, stepKind } from "./polling.js";

export const MODES = { two_phase_commit: "Two-Phase Commit", saga: "Saga" };

export const $ = (id) => document.getElementById(id);

// Calls this app's /api. A failed call throws an Error whose message is safe to
// show and whose `status` is the HTTP status (0 if the server was unreachable).
export async function api(path, options = {}) {
  let response;
  try {
    response = await fetch(path, {
      ...options,
      headers: { "Content-Type": "application/json", ...(options.headers || {}) },
    });
  } catch {
    const error = new Error("Could not reach the server. Please try again in a moment.");
    error.status = 0;
    throw error;
  }
  if (response.status === 204) return null;
  const body = await response.json().catch(() => ({}));
  if (!response.ok) {
    const title = body.title || "Request failed";
    const error = new Error(body.detail ? `${title}: ${body.detail}` : title);
    error.status = response.status;
    throw error;
  }
  return body;
}

export function showError(message) {
  const box = $("error");
  box.textContent = message;
  box.hidden = false;
}

export function clearError() {
  $("error").hidden = true;
  $("error").textContent = "";
}

export function cell(text) {
  const td = document.createElement("td");
  td.textContent = text;
  return td;
}

export function renderStatus(redemption) {
  const status = $("status");
  status.textContent = redemption.status.replaceAll("_", " ");
  status.className = `status ${outcome(redemption.status)}`;
  $("mode-label").textContent = MODES[redemption.coordination_mode] || redemption.coordination_mode;
  $("transaction").textContent = redemption.transaction_id;
}

export function renderTimeline(timeline) {
  const list = $("timeline");
  list.replaceChildren();
  for (const step of timeline) {
    const item = document.createElement("li");
    item.className = stepKind(step.to_status);
    const when = document.createElement("time");
    when.dateTime = step.created_at;
    when.textContent = new Date(step.created_at).toLocaleTimeString();
    const what = document.createElement("strong");
    what.textContent = `${step.from_status || "start"} → ${step.to_status}`;
    const why = document.createElement("span");
    why.className = "muted";
    why.textContent = step.reason ? ` ${step.reason}` : "";
    item.append(when, " ", what, why);
    list.append(item);
  }
}

export function showNotice(message) {
  $("notice").textContent = message || "";
  $("notice").hidden = !message;
}

// One table row per reward, each with a quantity box and a Redeem button.
export function renderRewards(body, rewards, onRedeem, maxQuantity = Infinity) {
  body.replaceChildren();
  if (rewards.length === 0) {
    const row = document.createElement("tr");
    const td = cell("No rewards are available right now.");
    td.colSpan = 5;
    row.append(td);
    body.append(row);
    return;
  }
  for (const reward of rewards) {
    const row = document.createElement("tr");
    const quantity = document.createElement("input");
    quantity.type = "number";
    quantity.min = "1";
    quantity.max = String(Math.max(1, Math.min(maxQuantity, reward.available_inventory)));
    quantity.value = "1";
    quantity.setAttribute("aria-label", `Quantity of ${reward.name}`);
    const button = document.createElement("button");
    button.type = "button";
    button.textContent = "Redeem";
    button.setAttribute("aria-label", `Redeem ${reward.name}`);
    button.addEventListener("click", () => onRedeem(reward, Number(quantity.value), button));
    const quantityCell = document.createElement("td");
    quantityCell.append(quantity);
    const actionCell = document.createElement("td");
    actionCell.append(button);
    row.append(
      cell(reward.name),
      cell(reward.point_cost.toLocaleString()),
      cell(String(reward.available_inventory)),
      quantityCell,
      actionCell,
    );
    body.append(row);
  }
}
