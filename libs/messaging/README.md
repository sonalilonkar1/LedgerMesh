# ledgermesh-messaging

Transactional inbox and outbox shared by the LedgerMesh services ([LM-019](https://github.com/sonalilonkar1/LedgerMesh/issues/21)).

Kafka delivers messages **at least once**. This library turns that into **exactly-once business effects**:

- **Outbox:** a service writes its outgoing events into an `outbox` table in the same database transaction as its business change. `OutboxPublisher` relays those rows to Kafka afterwards. Nothing is lost if the service crashes after committing, and nothing is published for a change that rolled back.
- **Inbox:** `process_once` records each consumed `event_id` in an `inbox` table in the same transaction as the handler's business change. A redelivered or concurrently delivered duplicate hits the primary key and is reported as a duplicate instead of being applied again.

## Usage

```python
from ledgermesh_messaging import InboxConsumer, OutgoingMessage, create_consumer


async def handle_deduct(session, envelope):
    # Business writes use the same session, so they commit with the inbox row.
    await deduct_points(session, envelope.aggregate_id, envelope.payload["points"])
    return [
        OutgoingMessage(topic="wallet.results", key=str(envelope.transaction_id), envelope=reply)
    ]


consumer = InboxConsumer(
    create_consumer(bootstrap, "wallet-service", "wallet.commands"),
    session_factory,
    name="wallet-saga",
    handler=handle_deduct,
)
```

Run one `OutboxPublisher(session_factory, create_producer(bootstrap), name="wallet")` per service. An advisory lock keeps a second replica idle.

## Kafka topics (LM-018)

All topics are declared in `topics.py`. Services import them instead of typing names, and build messages with `spec.message(envelope)` so the key is always right:

```python
from ledgermesh_messaging import WALLET_COMMANDS, enqueue

await enqueue(session, WALLET_COMMANDS.message(deduct_points_command))
```

| Topic | Key | Producer | Consumer group |
|---|---|---|---|
| `wallet.commands` | user ID (`aggregate_id` of a `wallet` envelope) | Coordinator | `wallet-saga` |
| `wallet.results` | `transaction_id` | Wallet | `coordinator-saga` |
| `catalog.commands` | reward ID (`aggregate_id` of a `reward` envelope) | Coordinator | `catalog-saga` |
| `catalog.results` | `transaction_id` | Catalog | `coordinator-saga` |
| `redemption.events` | `transaction_id` | Coordinator | `audit-ledger` |

- Commands are keyed by the wallet or reward they change, so every command for one user (or one reward) lands on the same partition of that topic and is read in the order it was published there. Sending a `reward` envelope to `wallet.commands` raises `TopicKeyError`.
- Results are keyed by `transaction_id` for stable transaction affinity within each topic. Kafka does not provide ordering across `wallet.results` and `catalog.results`; the Coordinator validates workflow step and causation before applying a result.
- Every topic above also has `<topic>.retry`, with the same key and partition count and consumed by `<group>.retry`, and `<topic>.dlq`, with 1 partition and no consumer group. [Retries, timeouts and dead letters](#retries-timeouts-and-dead-letters-lm-024) describes how LM-024 uses them.
- Retry topics preserve the original message key and partition count, but they are independent Kafka topics and therefore do not preserve ordering relative to the main topic. LM-024 and LM-026 must handle delayed and out-of-order retries explicitly.

**Kafka orders messages only within one partition of one topic.** A key gives stable partition affinity and ordering only within each individual topic partition. There is no order:

- between `wallet.results` and `catalog.results`, even for the same transaction;
- between a main topic and its `.retry` topic: if message A moves to `wallet.commands.retry` while a later message B stays on `wallet.commands`, B can be processed before A;
- between a source topic and its `.dlq` topic.

Consumers therefore never rely on Kafka for order across topics. They use `transaction_id`, `workflow_step`, `causation_id`, inbox idempotency and the LM-026 causal-ordering rules ([#28](https://github.com/sonalilonkar1/LedgerMesh/issues/28)) to defer or reject messages that are not currently applicable.
- Main and retry topics: 6 partitions, 7 days retention. Dead-letter topics: 30 days retention. All topics use `cleanup.policy=delete` and `min.insync.replicas` of 2, or 1 when the replication factor is 1.

### Creating the topics

```bash
uv run ledgermesh-topics --bootstrap-servers localhost:29092 --replication-factor 1
```

`localhost:29092` is the Kafka port of the local stack (`make infra-up`) and is also the default, so `uv run ledgermesh-topics` alone works against it. Set `LM_KAFKA_BOOTSTRAP` or pass `--bootstrap-servers` for any other broker.

The command is safe to run any number of times. It creates missing topics, re-applies mutable topic configurations (`cleanup.policy`, `retention.ms` and `min.insync.replicas`) to existing ones, and prints `created` or `ok` for each topic. Re-applying replaces a topic's whole set of overrides, so a setting changed by hand that is not declared here is reset to the broker default.

It never changes an existing topic's partition count or replication factor. If either differs, it stops with `TopicMismatchError` before applying any configuration:

- Adding partitions would move keys to other partitions and break per-key ordering for messages already in flight.
- `min.insync.replicas` is derived from the replication factor. Applying the value for factor 3 to a topic that has 1 replica would make every `acks=all` producer fail. Changing a replication factor needs a partition reassignment, which this command does not do.

`--replication-factor` must be at least 1.

Run it before starting any service, and disable `auto.create.topics.enable` on the broker, so that a typo in a topic name fails instead of silently creating a 1-partition topic.

## Ordering guarantees and limits

What the publisher **does** guarantee:

- Only one publisher per service sends at a time, and a failed send stops the batch, so it never reorders the rows it can see.
- Messages written in the same transaction, or by transactions that commit one after another, are published in that order.
- Kafka keeps that order per partition, because all messages with the same key go to the same partition and the producer is idempotent.

What it does **not** guarantee:

- **Causal order across concurrent transactions.** Outbox ids are assigned when a row is inserted, not when it commits. If transaction A gets id 10 and transaction B gets id 11, and B commits first, id 11 is published before id 10.
- **Order across different keys or topics.** Kafka only orders messages within one partition.

Strict per-aggregate and per-workflow ordering is therefore enforced by the receiver, using `aggregate_version`, `workflow_step` and `causation_id` (LM-026, [#28](https://github.com/sonalilonkar1/LedgerMesh/issues/28)), as described in the next section.

## Out-of-order messages (LM-026)

Three wrappers check a message before its handler runs. Each wraps an ordinary handler and runs inside the same database transaction as the inbox row, so the check, the business change and the replies commit together.

| Wrapper | Used by | Orders by |
|---|---|---|
| `in_version_order` | consumers of owner-emitted events, such as the Audit Ledger | `aggregate_version` per aggregate |
| `in_workflow_order` | participants: Wallet and Catalog command consumers | `workflow_step` per transaction |
| `matching_workflow_step` | the Coordinator's result consumer | the step and command each transaction is waiting for |

Per ADR-001, commands carry `aggregate_version: null` and are never ordered by version. Only events from the aggregate's owner are.

All three, with `Expectation` and the error types, are exported from `ledgermesh_messaging`.

### Events: `in_version_order`

```python
handler = in_version_order(record_event, consumer="audit-ledger")
```

Each consumer stores the latest version it applied for each aggregate in `aggregate_versions`.

| Incoming version | Outcome |
|---|---|
| at or below the latest | **stale**: ignored, recorded in the inbox |
| the next version | **applied**, and becomes the latest |
| further ahead | **future**: raises `FutureEventError`, which is retried and dead-lettered after `max_attempts` |

An event with no version raises `MissingVersionError` and is dead-lettered. An event with no `causation_id` raises `MissingCausationError` before its version is checked (see [Causation](#causation-and-malformed-messages)).

### Participants: `in_workflow_order`

```python
handler = in_workflow_order(handle_wallet_command, consumer="wallet-saga", on_stale=recorded_result)
```

A participant sees only its own steps of a transaction, so gaps between steps are normal. A compensation can also arrive before the forward command it cancels (ADR-001 section 7.1), so a participant cannot wait for missing steps. Instead it stores the highest step it has applied per transaction in `workflow_steps`:

- A **higher step** is applied, gaps included.
- A step **at or below** it is **stale** and never applied. Examples: a `wallet.deduct_points` arriving after its `wallet.refund_points`, or the same command resent with a new `event_id`.

A stale command runs `on_stale` instead of the handler. Its writes and replies commit with the inbox row, so the service can return its recorded result or the deterministic cancelled result of a compensation tombstone. The tombstone itself is service logic (LM-020, LM-021). By default a stale command is only logged and recorded.

### Coordinator: `matching_workflow_step`

```python
async def waiting_for(session, envelope):
    saga = await load_saga_for_update(session, envelope.transaction_id)
    if saga is None or saga.is_terminal:
        return None
    return Expectation(step=saga.current_step, causation_id=saga.current_command_id)


handler = matching_workflow_step(apply_result, expectation=waiting_for)
```

The Coordinator knows from its own state which step each transaction is waiting for and which command it sent for it. The lookup reads that state inside the same transaction and should lock the row.

| Incoming result | Outcome |
|---|---|
| the awaited step, caused by the awaited command | **applied** |
| an earlier step | **stale**: ignored, recorded in the inbox |
| the awaited step, but caused by another command | **wrong cause**: ignored, for example a reply to an earlier attempt |
| a later step | **future**: raises `FutureStepError`, which is retried and then dead-lettered (ADR-001 section 7) |
| a finished or unknown transaction (lookup returns `None`) | **ignored** (terminal-state rule, ADR-001 section 10) |

### Causation and malformed messages

`causation_id` may be null only for a transaction's **root** message. Which messages a consumer can receive as a root depends on its role, so each wrapper applies one shared rule (`require_causation`) with an explicit `root_step`:

| Wrapper | Root policy | A message without `causation_id` is accepted only if |
|---|---|---|
| `in_workflow_order` | `root_step = first_step` (default 1) | it is exactly at `first_step`: the transaction's first command |
| `matching_workflow_step` | no roots | never. A result always answers a command, so this holds at every step, including step 1 |
| `in_version_order` | no roots by default; pass `root_step=` to allow one | `root_step` is set and the event's `workflow_step` is exactly `root_step` |

The root step is exact. A message *before* the root step can't be a root either, so without a cause it is dead-lettered like any other malformed message. It never reaches `on_stale`, and never touches version or step state.

The rule runs before any state is read or written. A message that breaks it raises `MissingCausationError`, a `PermanentError`, so `InboxConsumer` **dead-letters** it. It is malformed rather than stale, so it is never applied and never recorded in the inbox as ignored. A message without `workflow_step` raises `MissingWorkflowStepError`, and is dead-lettered the same way.

Ignored messages are logged with their `transaction_id`, `event_id`, step and causation, and recorded in the inbox. A redelivery is then a plain duplicate.

### Tests

| Guarantee | Test |
|---|---|
| Events apply in version order; stale ones are ignored and recorded | `test_in_order_events_are_applied_and_the_latest_version_is_stored`, `test_older_version_is_ignored_without_running_the_handler`, `test_ignored_stale_event_is_recorded_so_redelivery_is_a_duplicate` |
| A future event waits for its predecessor, then is dead-lettered after bounded retries | `test_future_version_succeeds_after_its_predecessor_arrives`, `test_consumer_retries_a_future_event_then_dead_letters_it` |
| Concurrent events with one version apply once | `test_concurrent_events_with_the_same_version_apply_once` |
| A late forward command after its compensation is not applied, and `on_stale` can reply | `test_late_forward_command_after_its_compensation_is_not_applied`, `test_stale_command_runs_on_stale_and_publishes_its_reply` |
| A command resent with a new `event_id`, or delivered concurrently, applies once | `test_same_step_resent_with_a_new_event_id_is_not_applied_twice`, `test_concurrent_commands_for_one_step_apply_once` |
| The Coordinator applies only the awaited result | `test_coordinator_applies_the_awaited_result`, `test_coordinator_ignores_a_result_for_an_earlier_step`, `test_coordinator_ignores_a_result_caused_by_a_different_command` |
| A future result waits for its step, then is dead-lettered | `test_coordinator_defers_a_future_result_until_its_step`, `test_coordinator_dead_letters_a_result_that_never_becomes_current` |
| Results for finished transactions are ignored | `test_coordinator_ignores_results_for_finished_transactions` |
| Only a participant's root command may lack `causation_id` | `test_root_command_may_have_no_causation`, `test_later_command_without_causation_is_rejected`, `test_participant_accepts_an_uncaused_command_exactly_at_first_step`, `test_uncaused_command_below_first_step_is_dead_lettered_before_on_stale`, `test_caused_command_below_first_step_is_still_treated_as_stale`, `test_participant_dead_letters_a_later_command_without_causation` |
| A Coordinator result without `causation_id` is dead-lettered at every step, before any state lookup | `test_coordinator_dead_letters_a_result_without_causation_at_any_step`, `test_coordinator_rejects_an_uncaused_result_before_looking_up_state` |
| An event without `causation_id` is dead-lettered, not applied or recorded; `root_step` opts in to root events | `test_event_without_causation_is_dead_lettered_not_applied`, `test_uncaused_event_is_rejected_even_when_it_would_be_stale`, `test_root_event_may_omit_causation_when_the_consumer_allows_roots`, `test_uncaused_event_exactly_at_the_root_step_is_accepted`, `test_uncaused_event_below_the_root_step_is_dead_lettered`, `test_non_root_event_needs_causation_even_when_roots_are_allowed` |
| Messages without a version or workflow step are dead-lettered | `test_message_without_a_workflow_step_is_dead_lettered`, `test_consumer_dead_letters_an_event_without_a_version` |

## Retries, timeouts and dead letters (LM-024)

Every service worker passes a `FailureRouter` to its `InboxConsumer`s. A failing message then moves through three tiers:

| Tier | When | What happens |
|---|---|---|
| In-process attempts | `TransientError`, a database `OperationalError`, or a handler running longer than `handler_timeout_seconds` | Retried `attempts` times with exponential `backoff_seconds`. A timed-out attempt is cancelled and its transaction rolled back |
| Retry topic | the in-process attempts ran out | The **original value and key** are republished to `<topic>.retry`, with `lm-retry-count`, `lm-not-before-ms`, `lm-last-error` and the original topic/partition/offset. A second consumer (group `<group>.retry`) reads it once it is due. The main partition is not blocked |
| Dead-letter topic | `redeliveries` trips through the retry topic failed, or at once for an invalid envelope or a `PermanentError` | Published to `<topic>.dlq` with the reason headers below, and logged at error level |

Because the message value is never rewritten, **retries keep the `event_id` and `transaction_id`**. Both consumers use the same inbox name, so a retry of a message that did commit is reported as a duplicate, not applied twice.

```python
policy = RetryPolicy.from_env()          # LM_RETRY_* overrides, validated at startup
router = FailureRouter(producer, consumer="wallet-saga", policy=policy)
main = InboxConsumer(consumer, sessions, name="wallet-saga", handler=handler, router=router)
retries = InboxConsumer(
    create_retry_consumer(bootstrap, WALLET_COMMANDS),
    sessions, name="wallet-saga", handler=handler, router=router,
)
```

### Configuration

| Setting | Variable | Default |
|---|---|---|
| In-process attempts | `LM_RETRY_ATTEMPTS` | 3 |
| Backoff between attempts (doubles) | `LM_RETRY_BACKOFF_SECONDS` | 0.2 |
| Trips through the retry topic | `LM_RETRY_REDELIVERIES` | 5 |
| Delay before a redelivery (doubles) | `LM_RETRY_REDELIVERY_DELAY_SECONDS` | 5 |
| Cap on any wait | `LM_RETRY_MAX_DELAY_SECONDS` | 60 |
| Handler timeout per attempt | `LM_RETRY_HANDLER_TIMEOUT_SECONDS` | 30 |

An invalid value stops the worker at startup. Keep `LM_RETRY_MAX_DELAY_SECONDS` well below Kafka's `max.poll.interval.ms` (300 s), because the retry consumer waits for a message's due time between polls. Messages in one retry partition are processed in order, so a long delay can hold back shorter ones behind it.

### Dead-letter reasons

| Header | Meaning |
|---|---|
| `lm-dlq-reason` | `invalid_envelope`, `permanent_error` or `retries_exhausted` |
| `lm-dlq-error` | the final error (`repr`, at most 1000 characters) |
| `lm-last-error` | the error that sent it to the retry topic, if it went there |
| `lm-dlq-consumer` | the consumer group that gave up |
| `lm-dlq-failed-at` | when, in UTC |
| `lm-retry-count` | how many retry-topic trips it had |
| `lm-original-topic` / `-partition` / `-offset` | where it was first read |

To see them:

```bash
uv run ledgermesh-dlq wallet.commands.dlq
uv run ledgermesh-dlq wallet.commands.dlq --limit 20 --json
```

It reads the topic from the beginning without joining a consumer group, so it never moves anyone's offsets. Each line shows the reason, the consumer, the retry count, the event type, `event_id` and `transaction_id`, the original position and the error.

### Tests

| Guarantee | Test |
|---|---|
| Retry count, backoff and timeout are configurable and validated | `test_policy_reads_every_setting_from_the_environment`, `test_invalid_settings_fail_at_startup`, `test_backoff_and_redelivery_delay_double_up_to_the_cap` |
| Retries keep the original bytes, event and transaction ids, and first position | `test_first_retry_republishes_the_original_bytes_to_the_retry_topic`, `test_later_retries_keep_the_original_position_and_count_up` |
| Exhausted messages reach the source topic's DLQ | `test_exhausted_redeliveries_go_to_the_source_topics_dlq`, `test_every_main_and_retry_topic_routes_to_its_own_retry_and_dlq`, `test_a_message_that_keeps_failing_ends_on_the_dlq_with_its_reason` |
| A retried message applies once on the retry consumer | `test_exhausted_attempts_move_to_the_retry_topic_and_apply_there` |
| A slow handler times out, rolls back and is retried | `test_a_handler_that_exceeds_the_timeout_is_retried_not_applied` |
| Retry consumers wait until a message is due, and stop cleanly | `test_the_retry_consumer_waits_until_a_message_is_due`, `test_stopping_while_waiting_does_not_process_the_message` |
| The reason is recorded and readable | `test_dead_letter_headers_record_reason_error_consumer_and_time`, `test_describe_shows_reason_ids_and_origin_of_a_dead_letter`, `test_describe_handles_an_invalid_envelope` |

## Duplicate replay is opt-in

A duplicate always returns the stored result event ids, and its business change is never applied twice.

`process_once(..., republish_on_duplicate=True)` additionally queues the stored replies for publication again. Enable it only for a consumer whose sender retries with the **same** event id and needs the original reply, for example a participant answering a Coordinator that timed out. It is off by default because every replayed reply is itself a duplicate for its receiver: with replay enabled throughout a workflow, each duplicate re-sends the entire downstream chain. `test_duplicate_storm_across_services_terminates` shows that a workflow reaches a quiet state with exactly one effect per step in both modes.

## Failure backoff

When Kafka is unavailable, `publish_batch()` returns `BatchResult(failed=True)` and `run()` doubles its delay after each failed batch, from `poll_interval` up to `max_backoff`. The first successful batch resets it to `poll_interval`.

## Creating the tables (Alembic)

Adding the metadata only tells Alembic what the `inbox` and `outbox` tables should look like. Each service still has to generate and apply a migration:

```python
# services/<service>/migrations/env.py
from ledgermesh_messaging import metadata as messaging_metadata
from app.models import metadata as service_metadata

target_metadata = [service_metadata, messaging_metadata]
```

```bash
alembic revision --autogenerate -m "Add inbox and outbox tables"
alembic upgrade head
```

Check that the generated migration creates both tables and the partial index `ix_outbox_unpublished`. The metadata also contains the LM-026 tables `aggregate_versions` and `workflow_steps`. They are created by the same migration, and are only written by consumers that use the ordering wrappers.

This PR adds no service migrations because no services exist yet. Each service adds its migration when it starts using the library, using the migration setup from LM-005 ([#7](https://github.com/sonalilonkar1/LedgerMesh/issues/7)): Wallet in LM-020 ([#22](https://github.com/sonalilonkar1/LedgerMesh/issues/22)), Catalog in LM-021 ([#23](https://github.com/sonalilonkar1/LedgerMesh/issues/23)), and the Coordinator with LM-022 ([#24](https://github.com/sonalilonkar1/LedgerMesh/issues/24)).

## Guarantees and their tests

| Guarantee | Test |
|---|---|
| Business change, inbox row and outbox rows commit or roll back together | `test_business_update_inbox_and_outbox_commit_together`, `test_handler_failure_rolls_back_everything` |
| 25 concurrent deliveries of one event apply once | `test_concurrent_duplicates_apply_exactly_once` |
| A duplicate returns the stored outcome without re-queueing it | `test_duplicate_returns_stored_outcome_without_requeueing` |
| Opt-in replay re-queues the stored reply | `test_duplicate_with_replay_requeues_stored_reply` |
| A duplicate storm across three services terminates with one effect per step | `test_duplicate_storm_across_services_terminates` |
| Visible rows publish in id order; a send failure stops the batch | `test_publishes_in_insertion_order_and_marks_rows`, `test_kafka_failure_stops_batch_to_preserve_order` |
| Consecutive Kafka failures back off up to `max_backoff`, then reset | `test_consecutive_kafka_failures_back_off_up_to_the_limit`, `test_backoff_resets_after_successful_batch` |
| Crash after a Kafka send but before marking the row re-sends the same `event_id` | `test_crash_after_send_redelivers_same_event` |
| Only one publisher per service is active | `test_only_one_publisher_runs_at_a_time` |
| Crash after the database commit but before the offset commit is deduplicated on redelivery | `test_redelivery_after_crash_before_offset_commit_is_deduplicated` |
| Per-key order survives the full outbox → Kafka → inbox path | `test_outbox_to_inbox_preserves_per_key_order` |
| Wallet commands are keyed by user ID, Catalog commands by reward ID, results by transaction | `test_wallet_commands_are_keyed_by_user_id`, `test_catalog_commands_are_keyed_by_reward_id`, `test_results_and_events_are_keyed_by_transaction_id` |
| Each consumer group owns a documented set of topics | `test_consumer_group_ownership` |
| Main, retry and dead-letter topics are created with their declared partitions and configs | `test_declared_configs_of_main_retry_and_dead_letter_topics`, `test_created_topics_have_their_declared_layout_and_configs` |
| Topic bootstrap is repeatable and fixes setting drift | `test_second_run_is_a_no_op`, `test_rerun_restores_retention_drift` |
| A topic with the wrong partition count is reported, not changed | `test_existing_topic_with_wrong_partition_count_is_reported_not_changed` |
| A topic with a different replication factor is reported and its configs are left alone | `test_existing_topics_with_a_different_replication_factor_are_reported_not_changed` |
| A replication factor below 1 is rejected | `test_ensure_topics_rejects_a_replication_factor_below_one`, `test_cli_rejects_a_replication_factor_below_one` |

## Running the tests

Requires Docker and [uv](https://docs.astral.sh/uv/).

```bash
cd libs/messaging
docker compose -f docker-compose.test.yml up -d --wait
uv sync --python 3.12
uv run pytest
docker compose -f docker-compose.test.yml down -v
```

`uv run pytest -m "not integration"` runs only the envelope and topic catalog tests and needs no Docker.

GitHub Actions runs the full suite, including the PostgreSQL and Kafka integration tests, on every pull request that changes `libs/messaging` (`.github/workflows/messaging.yml`).

## Not yet included

- `EventEnvelope` is provisional until the shared contracts from LM-004 exist.
- Trace propagation (LM-033): `enqueue` adds the current `traceparent` to the outbox headers, `InboxConsumer` continues it, and retry/DLQ republishing keeps it. See `docs/tracing.md`.

## Worker metrics (LM-029)

Each long-running worker exposes a Prometheus text endpoint at `/metrics`.
Defaults bind to `127.0.0.1` so the endpoint is not exposed on the network:

| Worker | Default port | Port override |
|---|---:|---|
| Wallet Saga | 9101 | `WALLET_METRICS_PORT` |
| Catalog Saga | 9102 | `CATALOG_METRICS_PORT` |
| Coordinator Saga | 9103 | `COORDINATOR_METRICS_PORT` |
| Audit Ledger consumer | 9104 | `AUDIT_LEDGER_METRICS_PORT` |

Set `LEDGERMESH_METRICS_HOST=0.0.0.0` only when a container/network scraper
needs access, and restrict that port to trusted monitoring traffic. The
process-local counters are:

- `ledgermesh_inbox_duplicate_deliveries_total{consumer}` increments after a
  duplicate inbox claim commits;
- `ledgermesh_saga_rejections_total{consumer,service,reason}` increments when
  a Wallet deduction rejection or Catalog reservation rejection and its outbox
  reply commit. Catalog release rejections are compensation failures and are
  intentionally excluded from this business-rejection counter.

Rolled-back attempts are not counted. The duplicate-delivery database tests
scrape this endpoint and assert the counter deltas produced by concurrent
deliveries; they do not maintain simulated test-only metrics.
