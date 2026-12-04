"""Rewards Catalog Service database schema (LM-005).

The tables mirror the migrations in ``services/catalog/migrations``; the
schema drift test fails if the two disagree. Safety rules from ADR-001 are
enforced by the database itself:

- INV-02: available inventory is never negative and never exceeds the total.
- INV-03: at most one reservation per transaction (a redemption has one reward).
- ADR-001 7.1: a release that arrives before its reservation is stored as a
  ``tombstone`` row, so the late reservation conflicts instead of applying.
"""

from ledgermesh_messaging.schema import inbox, outbox
from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    Column,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    MetaData,
    String,
    Table,
    Text,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID

metadata = MetaData()

rewards = Table(
    "rewards",
    metadata,
    Column("reward_id", Text, primary_key=True),
    Column("name", Text, nullable=False),
    Column("point_cost", BigInteger, nullable=False),
    Column("total_inventory", Integer, nullable=False),
    Column("available_inventory", Integer, nullable=False),
    # Optimistic concurrency (ADR-001 section 8.4). Every reservation bumps it, so the
    # Catalog never rejects a request because of a version the Coordinator quoted.
    Column("version", BigInteger, nullable=False, server_default=text("0")),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    CheckConstraint("point_cost >= 1", name="ck_rewards_point_cost_positive"),
    CheckConstraint("total_inventory >= 0", name="ck_rewards_total_inventory_non_negative"),
    CheckConstraint("available_inventory >= 0", name="ck_rewards_available_inventory_non_negative"),
    CheckConstraint(
        "available_inventory <= total_inventory", name="ck_rewards_available_within_total"
    ),
    CheckConstraint("version >= 0", name="ck_rewards_version_non_negative"),
)

reservations = Table(
    "reservations",
    metadata,
    Column("id", BigInteger, primary_key=True, autoincrement=True),
    Column("transaction_id", UUID(as_uuid=True), nullable=False),
    Column("reward_id", Text, ForeignKey("rewards.reward_id"), nullable=False),
    Column("quantity", Integer, nullable=False),
    Column("status", String(16), nullable=False),
    # The command that created the row, for tracing a duplicate or late command.
    Column("event_id", UUID(as_uuid=True)),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    CheckConstraint(
        "status IN ('reserved', 'released', 'fulfilled', 'tombstone')",
        name="ck_reservations_status",
    ),
    CheckConstraint("quantity > 0", name="ck_reservations_quantity_positive"),
    # A redemption has exactly one reward (LM-004), so a transaction can reserve
    # once in total: never twice, and never a second, different reward.
    UniqueConstraint("transaction_id", name="uq_reservations_transaction"),
)

Index("ix_reservations_reward_id", reservations.c.reward_id)

participant_transactions = Table(
    "participant_transactions",
    metadata,
    # 2PC participant state for one redemption (ADR-001 section 6).
    Column("transaction_id", UUID(as_uuid=True), primary_key=True),
    Column("state", String(16), nullable=False),
    Column("correlation_id", UUID(as_uuid=True)),
    Column("reward_id", Text),
    Column("quantity", Integer),
    # Hash of the prepare request, so a different request with the same id gets 409.
    Column("request_hash", Text),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    CheckConstraint(
        "state IN ('PREPARED', 'COMMITTED', 'ABORTED', 'IN_DOUBT')",
        name="ck_participant_transactions_state",
    ),
    CheckConstraint(
        "quantity IS NULL OR quantity > 0", name="ck_participant_transactions_quantity_positive"
    ),
    # Exactly two shapes: an empty abort tombstone (ABORT before any PREPARE), or
    # a row that carries the full prepared request, whatever its state.
    CheckConstraint(
        "(state = 'ABORTED' AND correlation_id IS NULL AND request_hash IS NULL "
        "AND reward_id IS NULL AND quantity IS NULL) "
        "OR (correlation_id IS NOT NULL AND request_hash IS NOT NULL "
        "AND reward_id IS NOT NULL AND quantity IS NOT NULL)",
        name="ck_participant_transactions_request_identity",
    ),
)

# High-water mark shared by 2PC and Saga commands. It is committed before a
# 2PC prepare is issued, independently of the prepared business transaction.
participant_fencing_state = Table(
    "participant_fencing_state",
    metadata,
    Column("singleton_id", Integer, primary_key=True),
    Column("highest_token", BigInteger, nullable=False, server_default=text("0")),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    CheckConstraint("singleton_id = 1", name="ck_catalog_fencing_singleton"),
    CheckConstraint("highest_token >= 0", name="ck_catalog_fencing_token_non_negative"),
)

fencing_rejections = Table(
    "fencing_rejections",
    metadata,
    Column("id", BigInteger, primary_key=True, autoincrement=True),
    Column("transaction_id", UUID(as_uuid=True), nullable=False),
    Column("supplied_token", BigInteger, nullable=False),
    Column("highest_token", BigInteger, nullable=False),
    Column("command_type", String(64), nullable=False),
    Column("coordination_mode", String(32), nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    CheckConstraint(
        "supplied_token >= 0", name="ck_catalog_fencing_rejection_supplied_non_negative"
    ),
    CheckConstraint("highest_token >= 0", name="ck_catalog_fencing_rejection_highest_non_negative"),
)

# Durable Saga command outcomes. The inbox deduplicates one event_id; this table
# also makes a retry with a new event_id return the original transaction outcome.
catalog_saga_outcomes = Table(
    "catalog_saga_outcomes",
    metadata,
    Column("transaction_id", UUID(as_uuid=True), primary_key=True),
    Column("command_type", String(32), primary_key=True),
    Column("reward_id", Text, nullable=False),
    Column("quantity", Integer, nullable=False),
    Column("result_event_type", String(255), nullable=False),
    Column("result_payload", JSONB, nullable=False),
    Column("aggregate_version", BigInteger),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    CheckConstraint(
        "command_type IN ('reserve', 'release')",
        name="ck_catalog_saga_outcomes_command_type",
    ),
    CheckConstraint("quantity > 0", name="ck_catalog_saga_outcomes_quantity_positive"),
    CheckConstraint(
        "aggregate_version IS NULL OR aggregate_version >= 0",
        name="ck_catalog_saga_outcomes_version_non_negative",
    ),
)

inbox.to_metadata(metadata)
outbox.to_metadata(metadata)
