# LM-039 review fixes: apply and test

This is a repository-root overlay for the post-merge `feat/lm-039-fencing-tokens` branch. It contains only files changed for the review; it does not include a migration or replace unrelated project files.

## Apply

From the LedgerMesh repository root, after downloading this ZIP to `~/Downloads`:

```bash
unzip -o "$HOME/Downloads/LM039_review_fixes.zip" -d .
```

The archive paths are repository-relative. Read this guide at the repository root after extraction.

## What changed

- Coordinator 2PC prepare and commit/abort recovery calls ask the leadership lease for the current fencing token at each participant call, rather than reusing the token stored when the redemption was created.
- Coordinator Saga start, follow-up commands, compensation/refund, and retry commands are stamped with the active term. Results are checked against the durable command they answer, allowing an in-flight term-A command to be safely acknowledged after failover while its next command uses term B.
- Wallet and Catalog accept the optional `X-Fencing-Token` header on 2PC commit/abort calls and persist/reject/audit stale decisions, like prepare requests.
- Participant prepares hold a shared fencing lock while working. Same-term prepares can overlap; a term advance takes the exclusive lock and waits for in-flight prepares.
- Initial high-water-mark setup uses only a short exclusive section, then revalidates under a shared lock. This avoids deadlocking two simultaneous prepares that first establish the same term.
- A stale Wallet refund produces `wallet.refund_rejected`. The Coordinator reissues that refund under its current term; a successful retry reaches `COMPENSATED`.
- Existing 2PC test participants/adapters now accept and forward the decision fencing token, matching the updated Coordinator participant protocol.
- Regression tests cover per-call term refresh, 2PC recovery, stale refund handling, Saga failover/compensation, and concurrent same-term participant prepares.

## Test

First run the fast unit/API tests:

```bash
uv run ruff format --check services libs/contracts infra/scripts tests
uv run ruff check services libs/contracts infra/scripts tests
uv run pytest \
  services/coordinator/tests/test_two_phase_commit.py \
  services/wallet/tests/test_participant_api.py \
  services/catalog/tests/test_participant_api.py \
  services/catalog/tests/test_security.py -q
```

The database tests only need the Wallet PostgreSQL server; they do not need etcd or the application containers. Start that database, then run:

```bash
docker compose -f infra/compose.yaml up -d --wait wallet-db
uv run pytest \
  tests/db/test_fencing_tokens.py \
  tests/db/test_coordinator_saga.py \
  tests/db/test_wallet_participant.py \
  tests/db/test_catalog_participant.py -q
```

Finally, run the complete project checks:

```bash
make check
make db-test
git diff --check
```

Do not treat skipped database tests as a pass; they must execute against PostgreSQL. If the full `make infra-up` separately fails because an etcd member is unhealthy, that does not block these database tests; inspect it separately with `docker compose -f infra/compose.yaml logs etcd-3 --tail=100`. Review the diff before committing:

```bash
git status --short
git diff --stat
git diff
```

After committing, push normally if the remote branch has not been rewritten. If this branch was rebased and its remote still points to the pre-rebase history, verify the target branch and then use the guarded update:

```bash
git push --force-with-lease origin feat/lm-039-fencing-tokens
```

Do not use an unguarded `--force` push.
