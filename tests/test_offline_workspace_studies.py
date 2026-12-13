import json
from pathlib import Path

import pytest

from continuum.core.canonical import digest, json_bytes
from continuum.core.errors import ArtifactIntegrityError
from continuum.research import restoration_study, workspace_studies


def test_workspace_study_rejoins_draws_to_the_admitted_journal(tmp_path: Path) -> None:
    output = tmp_path / "continuations"
    report = workspace_studies.run(output, workspace_studies.Pilot(preset="smoke"))
    assert report == workspace_studies.audit(output)
    assert report.phase_counts == {"discovery": 24, "confirmation": 12, "reference": 12}
    assert (report.outcomes, report.scored, report.invalid, report.action_admissions) == (
        48,
        48,
        0,
        72,
    )
    assert len(report.roots) == 3
    assert tuple(contrast.n_valid_pairs for contrast in report.contrasts) == (6, 6)

    files = (output / "samples.jsonl", output / "report.json")
    samples = [json.loads(line) for line in files[0].read_bytes().splitlines()]
    row = samples[1]["sample"]
    row["draw"] = (row["draw"] + 1) % 4
    altered = b"".join(json_bytes(line) + b"\n" for line in samples)
    files[0].write_bytes(altered)
    manifest = json.loads(files[1].read_bytes())
    manifest["samples_sha256"] = digest(altered)
    files[1].write_bytes(json_bytes(manifest))
    with pytest.raises(ArtifactIntegrityError, match="branch receipts violate the protocol"):
        workspace_studies.audit(output)


def test_restoration_study_rechecks_retained_full_copy_content(tmp_path: Path) -> None:
    output = tmp_path / "restoration"
    report = restoration_study.run(output, 1)
    assert report == restoration_study.audit(output)
    assert len(report.summaries) == 6
    for trio in (report.summaries[:3], report.summaries[3:]):
        full, logical, streaming = trio
        assert (
            full.logical_bytes_total == logical.logical_bytes_total == streaming.logical_bytes_total
        )
        assert full.retained_bytes_total == full.logical_bytes_total
        assert logical.retained_bytes_total < full.retained_bytes_total
        assert streaming.retained_bytes_total > full.retained_bytes_total

    frame = output / "full-copy/boundary-repair-00/fixtures/frame-00.dat"
    frame.write_bytes(b"!" * frame.stat().st_size)
    with pytest.raises(ArtifactIntegrityError, match="workspace cut contents changed"):
        restoration_study.audit(output)
