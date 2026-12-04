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

Each prepare, Saga command, and 2PC decision checks the token by atomically
upserting the participant's singleton high-water row in a short transaction.
That transaction commits before business work begins; no global advisory or
high-water row lock is held while waiting on account, inventory, or prepared
transaction locks. This avoids a lock cycle between a transaction waiting on a
prepared resource and the decision needed to release that resource.

Saga inbox, business mutation, and outbox result remain atomic in their own
transaction. The fencing check is a separate short transaction, so a failed
business attempt can still advance the participant's observed term. As usual,
a participant rejects an old term after it has observed a newer token.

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
