# Coordinator fencing tokens (LM-039)

When Coordinator leadership is enabled, `EtcdLeadership` reads the etcd
leadership key's `create_revision` after acquiring the lease. That cluster-wide
revision is the Coordinator term's fencing token: recreating the key for a
later lease yields a larger token. The public redemption request persists the
creation term in `redemptions.fencing_token` for history, but workers obtain
the active term immediately before every outbound command. Saga start,
participant-result follow-up, refund/release compensation, 2PC prepare, and
2PC commit/abort recovery calls therefore carry the current token, not the
creation token. With leadership disabled for local/test use, the Coordinator
uses token `0`.

Wallet and Catalog each own a `participant_fencing_state` high-water mark in
their own database. Before applying a Saga command or starting a 2PC prepare,
the participant atomically advances the mark if the supplied token is greater
than or equal to the stored value. A lower token is rejected before business
state is changed. The rejection is written to the participant's
`fencing_rejections` table; Saga consumers also return a result with reason
`stale_fencing_token`, while 2PC prepare returns HTTP 409 so the Coordinator
records a NO vote and decides abort.

2PC prepares use a shared advisory lock while business preparation is in
progress, allowing unrelated prepares in the same term to proceed
concurrently. Advancing the term takes the matching exclusive lock, waits for
in-flight prepares, advances the high-water mark, and downgrades to shared for
the new prepare. Saga and 2PC decision-token updates take the exclusive
transaction-scoped lock, so they cannot advance the term across an in-flight
prepare. Saga checks execute in the same transaction as their inbox, business
mutation and outbox result.

This is the standard downstream fencing guarantee: an old token is rejected
after the participant has observed a newer token. It does not prove to a
participant that an unseen token is stale before any newer-term command has
reached that participant. A future leadership integration may proactively
advance both participant high-water marks on term acquisition if that stronger
property is required.

2PC COMMIT/ABORT endpoints carry `X-Fencing-Token` too. Recovery under a new
leader uses its current token to finalize an already-durable decision; an old
leader's delayed finalization request is rejected. Inspect rejections with:

```sql
SELECT transaction_id, supplied_token, highest_token, command_type,
       coordination_mode, created_at
FROM fencing_rejections
ORDER BY id DESC;
```

The schema changes are additive. Apply them through the normal service
migrations before starting updated Wallet and Catalog instances.
