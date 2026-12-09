"""The fixed list of failure scenarios the lab can run (LM-058).

A browser can only name one of these ids. Everything else (the fault, the
Kafka topic, how many requests, how long to wait) is fixed here on the server,
so no request can choose an arbitrary fault, topic, user count or duration.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass

# Rewards seeded by infra/staging/demo_rewards.py for the lab only. Their ids
# start with "lab-", which the web app never lists in the public rewards table.
LAB_PREFIX = "lab-"
STICKER = "lab-sticker"  # 100 points: duplicate and reorder runs redeem it 1-2 times
HEADPHONES = "lab-headphones"  # 600 points: a 1,000-point wallet can afford only one

# Hard limits for every run, whatever the scenario.
MAX_RUN_SECONDS = 150
MAX_CONCURRENT_REQUESTS = 20


@dataclass(frozen=True)
class Scenario:
    id: str
    title: str
    coordination_mode: str
    fault: str
    description: str
    expected: str
    # Bounds, shown on the page so a viewer can see the run is limited.
    requests: int
    concurrency: int
    timeout_seconds: int
    # The recorded local run for the same scenario (LM-044 evidence index).
    evidence: str

    def view(self) -> dict[str, object]:
        return asdict(self)


EVIDENCE_INDEX = "docs/demo/LM-044-backup-evidence.md"

SCENARIOS: dict[str, Scenario] = {
    scenario.id: scenario
    for scenario in (
        Scenario(
            id="saga-duplicate",
            title="Saga: duplicate message",
            coordination_mode="saga",
            fault="Duplicate delivery on wallet.commands",
            description=(
                "Starts one Saga redemption, waits for the Wallet to process its "
                "'deduct points' command, then publishes an exact copy of that command "
                "(same event id) to Kafka again."
            ),
            expected=(
                "The Wallet's inbox discards the copy: the redemption completes and "
                "the points are deducted exactly once."
            ),
            requests=1,
            concurrency=1,
            timeout_seconds=90,
            evidence=EVIDENCE_INDEX,
        ),
        Scenario(
            id="saga-reorder",
            title="Saga: out-of-order messages",
            coordination_mode="saga",
            fault="Out-of-order delivery on catalog.commands",
            description=(
                "Starts two Saga redemptions of the same reward, waits until the Catalog "
                "has handled both 'reserve' commands, then publishes copies of them again "
                "with the newer one first."
            ),
            expected=(
                "The Catalog ignores the old commands arriving late: no redemption moves "
                "backward, no new transitions appear, and stock and points change only "
                "once per redemption."
            ),
            requests=2,
            concurrency=1,
            timeout_seconds=90,
            evidence=EVIDENCE_INDEX,
        ),
        Scenario(
            id="2pc-race",
            title="2PC: balance race",
            coordination_mode="two_phase_commit",
            fault="20 concurrent redemptions against one 1,000-point wallet",
            description=(
                "Sends 20 redemptions of a 600-point reward at the same moment, all for "
                "one wallet with 1,000 points, using Two-Phase Commit."
            ),
            expected=(
                "Exactly one redemption is COMMITTED, every other one is ABORTED, and the "
                "balance ends at 400 points: never negative."
            ),
            requests=MAX_CONCURRENT_REQUESTS,
            concurrency=MAX_CONCURRENT_REQUESTS,
            timeout_seconds=120,
            evidence=EVIDENCE_INDEX,
        ),
        Scenario(
            id="saga-race",
            title="Saga: balance race",
            coordination_mode="saga",
            fault="20 concurrent redemptions against one 1,000-point wallet",
            description=(
                "Sends 20 redemptions of a 600-point reward at the same moment, all for "
                "one wallet with 1,000 points, using the Saga."
            ),
            expected=(
                "Exactly one redemption is COMPLETED, every other one is FAILED, and the "
                "balance ends at 400 points: never negative."
            ),
            requests=MAX_CONCURRENT_REQUESTS,
            concurrency=MAX_CONCURRENT_REQUESTS,
            timeout_seconds=120,
            evidence=EVIDENCE_INDEX,
        ),
        Scenario(
            id="coordinator-failover",
            title="Coordinator failover with fencing",
            coordination_mode="two_phase_commit",
            fault="The leader Coordinator gives up its etcd lease",
            description=(
                "Starts a 2PC redemption on the leader Coordinator, then makes that leader "
                "give up its etcd lease and stay out of the election for 30 seconds. The "
                "follower must take over with a larger fencing token."
            ),
            expected=(
                "The follower becomes leader with a larger fencing token, the in-flight "
                "redemption still reaches a final state, a new redemption commits under "
                "the new leader, and the Wallet rejects the old leader's token (HTTP 409)."
            ),
            requests=2,
            concurrency=1,
            timeout_seconds=MAX_RUN_SECONDS,
            evidence=EVIDENCE_INDEX,
        ),
    )
}
