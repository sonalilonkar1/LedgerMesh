// Labels on the failure lab page (LM-058): a stale or partial result must
// never look like evidence. Run by test_lab.py with `node --test`.
import assert from "node:assert/strict";
import { test } from "node:test";

import {
  MAX_BACKOFF_MS,
  POLL_MS,
  accessState,
  boundsText,
  invariantBadge,
  isRunFinished,
  nextPollDelay,
  runBadge,
  statusKind,
} from "../app/static/lab-view.js";

test("only passed runs are green", () => {
  assert.equal(runBadge("passed").kind, "success");
  for (const state of ["running", "unverified"]) assert.equal(runBadge(state).kind, "pending");
  for (const state of ["failed", "error"]) assert.equal(runBadge(state).kind, "failure");
  assert.equal(runBadge("error").text, "Could not run");
  assert.equal(runBadge("something-new").text, "Unknown");
});

test("runs stop polling only in a final state", () => {
  for (const state of ["passed", "unverified", "failed", "error"]) assert.ok(isRunFinished(state));
  assert.ok(!isRunFinished("running"));
});

test("a fresh clean invariant check is the only clean result", () => {
  assert.deepEqual(invariantBadge({ state: "fresh", total: 0 }), {
    text: "Fresh check: 0 violations",
    kind: "success",
  });
  assert.equal(invariantBadge({ state: "fresh", total: 3 }).kind, "failure");
});

test("a stale invariant result is never shown as a clean zero", () => {
  const badge = invariantBadge({ state: "stale", total: 0 });
  assert.equal(badge.kind, "pending");
  assert.match(badge.text, /^Stale/);
  for (const state of ["unavailable", "skipped", "pending", undefined]) {
    const other = invariantBadge(state ? { state } : undefined);
    assert.notEqual(other.kind, "success");
    assert.doesNotMatch(other.text, /0 violations/);
  }
});

test("transaction statuses use the demo's colours", () => {
  assert.equal(statusKind("COMMITTED"), "success");
  assert.equal(statusKind("COMPLETED"), "success");
  for (const status of ["ABORTED", "FAILED", "COMPENSATED"]) assert.equal(statusKind(status), "failure");
  assert.equal(statusKind("PREPARING"), "pending");
  assert.equal(statusKind(undefined), "pending");
});

test("polling backs off after failures but never stops", () => {
  assert.equal(nextPollDelay(0), POLL_MS);
  assert.ok(nextPollDelay(1) > POLL_MS);
  assert.equal(nextPollDelay(50), MAX_BACKOFF_MS);
});

test("bounds and access state are described plainly", () => {
  assert.equal(
    boundsText({ requests: 20, concurrency: 20, timeout_seconds: 120 }),
    "20 requests, 20 at once, at most 120 s",
  );
  assert.equal(boundsText({ requests: 1, concurrency: 1, timeout_seconds: 90 }), "1 request, at most 90 s");
  assert.equal(accessState({ can_unlock: false, unlocked: false }), "disabled");
  assert.equal(accessState({ can_unlock: true, unlocked: false }), "locked");
  assert.equal(accessState({ can_unlock: true, unlocked: true }), "unlocked");
});
