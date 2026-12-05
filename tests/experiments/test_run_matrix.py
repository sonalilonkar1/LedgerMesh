from __future__ import annotations

from pathlib import Path

from tests.experiments.run_matrix import configurations, load_config


def test_matrix_has_at_least_three_trials_and_both_modes():
    config = load_config(Path(__file__).with_name("matrix.json"))
    assert config["trials"] >= 3
    modes = {mode for item in configurations(config) for mode in item.modes}
    assert modes == {"two_phase_commit", "saga"}


def test_every_configuration_has_a_name_and_applicable_mode():
    config = load_config(Path(__file__).with_name("matrix.json"))
    assert all(item.name and item.modes for item in configurations(config))
