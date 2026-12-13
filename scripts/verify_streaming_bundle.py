"""Verify a large two-root portable bundle using independent tree fingerprints."""

import argparse
import json
from functools import partial
from pathlib import Path
from tempfile import TemporaryDirectory

from measure_streaming_store import (
    MIB,
    bytes_retained,
    copy_tree,
    mutate,
    peak_rss_bytes,
    populate,
    timed,
    tree,
)

from continuum.streaming_bundle import audit_bundle, restore_backup
from continuum.streaming_store import StreamingStore


def run(parent: Path) -> dict[str, object]:
    phases = {}
    with TemporaryDirectory(prefix="portable-", dir=parent) as tmp:
        home = Path(tmp)
        source = home / "base"
        sibling = home / "sibling"
        files = populate(source, 100 * MIB, 384)
        copy_tree(source, sibling)
        mutated_files, mutated_bytes = mutate(sibling, files, 1)
        expected = {name: tree(path) for name, path in (("base", source), ("sibling", sibling))}
        original = StreamingStore(home / "store")
        refs = {}
        for name, path in (("base", source), ("sibling", sibling)):
            refs[name], phases[f"capture_{name}"] = timed(
                partial(original.capture_workspace, path, root=name)
            )
        bundle = home / "bundle"
        identity, phases["backup"] = timed(partial(original.backup, bundle, roots=tuple(refs)))
        descendants = list(bundle.rglob("*"))
        includes_root = [bundle, *descendants]
        fingerprint = tree(bundle)
        for path in sorted(includes_root, key=lambda path: len(path.parts), reverse=True):
            path.chmod(0o555 if path.is_dir() else 0o444)
        try:
            audited, phases["read_only_audit"] = timed(
                partial(audit_bundle, bundle, expected_digest=identity)
            )
            restored, phases["fresh_store_import"] = timed(
                partial(restore_backup, bundle, home / "import", expected_digest=identity)
            )
            assert tree(bundle) == fingerprint
        finally:
            for path in sorted(includes_root, key=lambda path: len(path.parts)):
                path.chmod(0o700 if path.is_dir() else 0o600)
        assert {root.name: root.workspace for root in audited.roots} == refs
        assert audited.logical_file_bytes == 200 * MIB
        assert audited.unique_blob_bytes == 100 * MIB + mutated_bytes
        targets = {}
        for name, ref in refs.items():
            assert restored.root_reference(name) == ref
            targets[name] = home / f"restored-{name}"
            _, phases[f"restore_{name}"] = timed(
                partial(restored.restore_workspace, ref, targets[name])
            )
            assert tree(targets[name]) == expected[name]
        (targets["sibling"] / "assets" / "empty.bin").write_bytes(b"restored sibling mutation")
        assert tree(targets["base"]) == expected["base"]
        restored.restore_workspace(refs["sibling"], home / "verify-sibling")
        assert tree(home / "verify-sibling") == expected["sibling"]
        return {
            "bundle_identity": identity,
            "bundle_tree": vars(fingerprint),
            "bundle_physical": bytes_retained(bundle),
            "bundle_manifest": audited.model_dump(mode="json"),
            "expected_source_trees": {name: vars(record) for name, record in expected.items()},
            "fresh_store_physical": bytes_retained(restored.root),
            "mutated_files": mutated_files,
            "mutated_bytes": mutated_bytes,
            "peak_rss_bytes": peak_rss_bytes(),
            "phases": phases,
            "verified_read_only_import_and_sibling_isolation": True,
        }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    result = run(args.output.absolute().parent)
    with args.output.open("x", encoding="utf-8") as report:
        report.write(json.dumps(result, indent=2, sort_keys=True) + "\n")


if __name__ == "__main__":
    main()
