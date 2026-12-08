// How the failure lab page labels runs (LM-058). Pure functions, tested with
// Node in services/web/tests/lab.test.mjs.
//
// The rule that matters most: only a run whose checks held AND whose
// invariant check ran after it is shown as passed. Anything else says plainly
// what is missing, so a stale or partial result is never read as evidence.

import { outcome } from "./polling.js";

export const RUN_FINAL = new Set(["passed", "unverified", "failed", "error"]);

const RUN_LABELS = {
  running: { text: "Running", kind: "pending" },
  passed: { text: "Passed", kind: "success" },
  unverified: { text: "Unverified", kind: "pending" },
  failed: { text: "Failed", kind: "failure" },
  error: { text: "Could not run", kind: "failure" },
};

export function runBadge(state) {
  return RUN_LABELS[state] || { text: "Unknown", kind: "pending" };
}

export function isRunFinished(state) {
  return RUN_FINAL.has(state);
}

// The invariant result as one line. "fresh" with zero violations is the only
// clean result; a stale result keeps its numbers but is labelled stale.
export function invariantBadge(invariants) {
  const state = invariants?.state || "pending";
  const total = invariants?.total;
  switch (state) {
    case "fresh":
      return total === 0
        ? { text: "Fresh check: 0 violations", kind: "success" }
        : { text: `Fresh check: ${total} violations`, kind: "failure" };
    case "stale":
      return {
        text: `Stale: no check ran after this run (last result ${total ?? "?"} violations)`,
        kind: "pending",
      };
    case "unavailable":
      return { text: "Invariant check unavailable", kind: "pending" };
    case "skipped":
      return { text: "Not checked: the run did not complete", kind: "pending" };
    default:
      return { text: "Waiting for the invariant check…", kind: "pending" };
  }
}

// A transaction's status pill uses the same colours as the guest demo.
export function statusKind(status) {
  return status ? outcome(status) : "pending";
}

export const POLL_MS = 1500;
export const MAX_BACKOFF_MS = 10_000;

// While a run is in progress, poll every POLL_MS; after failed polls back off
// (never give up: a run always ends on the server).
export function nextPollDelay(failures) {
  if (failures <= 0) return POLL_MS;
  return Math.min(MAX_BACKOFF_MS, POLL_MS * 2 ** failures);
}

export function boundsText(scenario) {
  const requests = scenario.requests === 1 ? "1 request" : `${scenario.requests} requests`;
  const parallel = scenario.concurrency > 1 ? `, ${scenario.concurrency} at once` : "";
  return `${requests}${parallel}, at most ${scenario.timeout_seconds} s`;
}

// What the access panel shows.
export function accessState(overview) {
  if (!overview.can_unlock) return "disabled";
  if (overview.unlocked) return "unlocked";
  return "locked";
}

export function shortId(id) {
  return id ? String(id).slice(0, 8) : "";
}
