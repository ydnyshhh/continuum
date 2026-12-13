"""Independent small goldens for held-out attribution and raw replay."""

from fractions import Fraction
from pathlib import Path

import pytest

from continuum.core.errors import ArtifactIntegrityError
from continuum.research._r0b_fixture import (
    ARMS,
    Family,
    Root,
    State,
    enumerate_q,
    exact_q,
    historical,
    protocol,
    roots,
    sample_tapes,
    simulate,
)
from continuum.research.r0b import Manifest, audit, run
from continuum.v2 import bytes_identity, decode_record, encode_record


@pytest.mark.parametrize(
    ("family", "original", "change"),
    (
        ("delayed", Fraction(21, 64), Fraction(129, 256)),
        ("interaction", Fraction(237, 1024), Fraction(1173, 4096)),
        ("recovery", Fraction(471, 1024), Fraction(2379, 4096)),
        ("null", Fraction(3, 16), Fraction(3, 16)),
    ),
)
def test_independent_known_values(family: Family, original: Fraction, change: Fraction) -> None:
    example = Root(
        root_id=bytes_identity(b"hand-designed"),
        split="test",
        family=family,
        ordinal=0,
        horizon=3,
        consequential=0,
        reward_floor=3,
        original_signal=4,
        original_support=5,
        candidates=(ARMS, ARMS, ARMS),
        mutations=(3, 1, 2),
    )
    cut, *_ = historical(example, protocol("smoke"))
    assert cut.state == State()
    assert exact_q(example, cut, "original") == original
    assert exact_q(example, cut, "change") == change
    assert exact_q(example, cut, "equivalent") == original
    assert enumerate_q(example, cut, "original") == original
    assert enumerate_q(example, cut, "change") == change


def test_frozen_roles_and_non_degenerate_null() -> None:
    registered = protocol()
    fixtures = roots(registered)
    groups = {
        split: {row.root_id for row in fixtures if row.split == split} for split in ("dev", "test")
    }
    assert len(groups["dev"]) == 12 and len(groups["test"]) == 36
    assert groups["dev"].isdisjoint(groups["test"])
    assert set.union(*groups.values()).isdisjoint(root.root_id for root in roots(protocol("smoke")))
    assert len({row.horizon for row in fixtures if row.split == "test"}) == 4
    assert len({row.consequential for row in fixtures if row.split == "test"}) >= 4
    assert {len(menu) for row in fixtures for menu in row.candidates} == {2, 3, 4}
    root = next(row for row in fixtures if row.family == "null" and row.split == "test")
    cut = historical(root, registered)[root.consequential]
    discovery = sample_tapes(root, cut, registered.discovery_seed, "discovery", 0)
    confirmation = sample_tapes(root, cut, registered.confirmation_seed, "confirmation", 64)
    assert set(discovery).isdisjoint(confirmation)
    assert exact_q(root, cut, "original") == exact_q(root, cut, "change")
    assert simulate(root, cut, "original", discovery) != simulate(root, cut, "change", discovery)


def test_exact_replay_refuses_a_rehashed_raw_stream(tmp_path: Path) -> None:
    output = tmp_path / "calibration"
    first = run(output, protocol("smoke"))
    snapshot = {path.name: path.read_bytes() for path in output.iterdir()}
    assert audit(output) == first
    assert {path.name: path.read_bytes() for path in output.iterdir()} == snapshot
    assert first.enumerated_reference_matches == first.exact_values
    assert first.discovery_rollouts == first.exact_values * 64
    assert first.confirmation_rollouts == 6 * first.test_roots * 128
    assert first.paid_provider_calls == 0
    assert first.prefixes[0].stochastic_null_contrasts > 0
    tampered = snapshot["discovery.jsonl"].replace(b'"arm":"original"', b'"arm":"boost"', 1)
    assert tampered != snapshot["discovery.jsonl"]
    (output / "discovery.jsonl").write_bytes(tampered)
    manifest = decode_record(Manifest, snapshot["manifest.json"])
    forged = Manifest(files={**manifest.files, "discovery.jsonl": bytes_identity(tampered)})
    (output / "manifest.json").write_bytes(encode_record(forged))
    with pytest.raises(ArtifactIntegrityError, match="discovery.jsonl"):
        audit(output)
