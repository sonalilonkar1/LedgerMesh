from __future__ import annotations

from pathlib import Path

import pytest

from tests.experiments.run_matrix import configurations, delta, load_config


def test_matrix_has_at_least_three_trials_and_both_modes():
    config = load_config(Path(__file__).with_name("matrix.json"))
    assert config["trials"] >= 3
    modes = {mode for item in configurations(config) for mode in item.modes}
    assert modes == {"two_phase_commit", "saga"}


def test_every_configuration_has_a_name_and_applicable_mode():
    config = load_config(Path(__file__).with_name("matrix.json"))
    assert all(item.name and item.modes for item in configurations(config))


def test_metric_delta_sums_families_and_never_goes_negative_after_restart():
    before = {"ledgermesh_retries": 9, "ledgermesh_retries_created": 2}
    after = {"ledgermesh_retries": 3, "ledgermesh_retries_created": 5}
    assert delta(after, before, "ledgermesh_retries") == 5
