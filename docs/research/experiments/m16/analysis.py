"""Verify or retain a compact public subset of a complete M16 synthesis."""

import argparse
import json
import shutil
from pathlib import Path
from typing import cast

from continuum.artifacts import staged_output
from continuum.core.canonical import json_bytes
from continuum.research.records import file_sha


def record(path: Path) -> dict[str, object]:
    data: object = json.loads(path.read_bytes())
    if not isinstance(data, dict):
        raise ValueError(f"{path.name} must contain one research manifest")
    return cast(dict[str, object], data)


def verified_files(root: Path, name: str) -> dict[str, str]:
    manifest = record(root / name)
    if manifest.get("schema_version") != 1:
        raise ValueError(f"unsupported {name} version")
    files = manifest.get("files")
    if not isinstance(files, dict) or not files:
        raise ValueError("missing research manifest inventory")
    entries = cast(dict[str, str], files)
    for relative, expected in entries.items():
        path = (root / relative).resolve(strict=True)
        if not path.is_relative_to(root.resolve()) or file_sha(path) != expected:
            raise ValueError(f"research manifest digest mismatch for {relative}")
    return entries


def excerpts(path: Path, count: int) -> bytes:
    with path.open("rb") as stream:
        return b"".join(stream.readline() for _ in range(count))


def sample_allocations(path: Path) -> tuple[bytes, bytes]:
    samples: dict[tuple[str, str, bool], bytes] = {}
    with path.open("rb") as stream:
        for line in stream:
            pair = json.loads(line)
            invalid = (
                pair["original"]["invalid_reason"] is not None
                or pair["alternative"]["invalid_reason"] is not None
            )
            cohort = (
                "confirmation"
                if pair["decision"]["reason"] == "fixed_confirmation"
                else "discovery"
            )
            samples.setdefault((pair["phase"], cohort, invalid), line)
            if len(samples) == 8:
                break
    if len(samples) != 8:
        raise ValueError("R3 evidence does not contain each registered sample category")
    return (
        b"".join(samples.values()),
        b"".join(line for (*_, invalid), line in samples.items() if invalid),
    )


def retain(args: argparse.Namespace) -> None:
    inputs = verified_files(args.synthesis, "run_manifest.json")
    data = record(args.synthesis / "data_manifest.json")
    source_digests = cast(dict[str, dict[str, str]], data["source_evidence_digests"])
    for study, directory in (
        ("r0", args.r0),
        ("r1", args.r1),
        ("r3", args.r3),
        ("r6", args.workspace),
    ):
        if any(file_sha(directory / name) != sha for name, sha in source_digests[study].items()):
            raise ValueError(f"{study} inputs differ from the synthesized source inventory")
    with staged_output(args.output) as stage:
        for relative in (*inputs, "run_manifest.json"):
            destination = stage / relative
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(args.synthesis / relative, destination)
        sample = stage / "samples"
        sample.mkdir()
        (sample / "r0-outcomes.jsonl").write_bytes(excerpts(args.r0 / "outcomes.jsonl", 256))
        (sample / "r0-exact.jsonl").write_bytes(excerpts(args.r0 / "exact.jsonl", 1))
        (sample / "r0-plans.jsonl").write_bytes(excerpts(args.r0 / "plans.jsonl", 2))
        (sample / "r1-outcomes.jsonl").write_bytes(excerpts(args.r1 / "outcomes.jsonl", 112))
        (sample / "r1-usage.jsonl").write_bytes(excerpts(args.r1 / "usage.jsonl", 112))
        shutil.copyfile(args.r1 / "invalid_attempts.jsonl", sample / "r1-invalid-attempts.jsonl")
        shutil.copyfile(args.r1 / "data_manifest.json", sample / "r1-data.json")
        r3_rows, r3_invalid = sample_allocations(args.r3 / "pairs.jsonl")
        (sample / "r3-pairs.jsonl").write_bytes(r3_rows)
        (sample / "r3-invalid-pairs.jsonl").write_bytes(r3_invalid)
        for name in source_digests["r6"]:
            shutil.copyfile(args.workspace / name, sample / f"r6-{name}")
        publication = {
            "schema_version": 1,
            "files": {
                path.relative_to(stage).as_posix(): file_sha(path)
                for path in sorted(stage.rglob("*"))
                if path.is_file()
            },
        }
        (stage / "publication_manifest.json").write_bytes(json_bytes(publication))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    retain_parser = commands.add_parser("retain")
    for argument in ("synthesis", "r0", "r1", "r3", "workspace", "output"):
        retain_parser.add_argument(f"--{argument}", type=Path, required=True)
    verify_parser = commands.add_parser("verify")
    verify_parser.add_argument("root", type=Path)
    args = parser.parse_args()
    if args.command == "retain":
        retain(args)
    else:
        publication = verified_files(args.root, "publication_manifest.json")
        verified_files(args.root, "run_manifest.json")
        print(f"Verified {len(publication)} published evidence files.")


if __name__ == "__main__":
    main()
