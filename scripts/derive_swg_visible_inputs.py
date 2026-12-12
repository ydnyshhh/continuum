"""Derive the retained public-only fixture data from two audited upstream sources."""

import argparse
import ast
import csv
import io
import json
import random
from collections.abc import Callable
from copy import deepcopy
from hashlib import sha256
from pathlib import Path
from textwrap import dedent
from types import SimpleNamespace
from typing import cast

REPOSITORY = "https://github.com/ydnyshhh/synthetic-workspace-gym"
REVISION = "f9b783b2733b70539820b9fabd3fb933ae26614b"
_GENERATOR_DIRECTORY = "src/synthetic_workspace_gym/generators/"
_SEED = 1
_DIFFICULTY = 1
_TABULAR = "13015d0b675d1ea78a3948664b415399169821c6b320626bcbb76ed74ad4ddbc"
_RETRIEVAL = "9bc695e1da0d8312ba404c9708f0d2993d2b5e82208759558ce2fb44b534f4da"
_MAX_SOURCE_BYTES = 1024 * 1024


def _source(path: Path, expected: str) -> dict[str, ast.FunctionDef]:
    with path.open("rb") as source:
        raw = source.read(_MAX_SOURCE_BYTES + 1)
    if len(raw) > _MAX_SOURCE_BYTES or sha256(raw).hexdigest() != expected:
        raise ValueError("source bytes differ from the audited pinned generator")
    return {
        node.name: node
        for node in ast.parse(raw, filename=path.name).body
        if isinstance(node, ast.FunctionDef)
    }


def _is_assignment(node: ast.stmt, name: str) -> bool:
    return isinstance(node, ast.Assign) and any(
        isinstance(target, ast.Name) and target.id == name for target in node.targets
    )


def _tabular(path: Path) -> dict[str, str]:
    definitions = _source(path, _TABULAR)
    function = definitions["build_supplier_restock_summary_scenario"]
    generation_boundary = next(
        i for i, node in enumerate(function.body) if _is_assignment(node, "pending_lookup")
    )
    visible = next(node for node in function.body if _is_assignment(node, "files"))
    function.body = [*function.body[:generation_boundary], visible, *_return("files")]
    return _run(function, [definitions["csv_text"]], "supplier_restock_summary")


def _retrieval(path: Path) -> dict[str, str]:
    definitions = _source(path, _RETRIEVAL)
    function = definitions["build_service_config_reconciliation_scenario"]
    boundary = next(i for i, node in enumerate(function.body) if isinstance(node, ast.If))
    difficulty_one = cast(ast.If, function.body[boundary])
    if ast.unparse(difficulty_one.test) != "difficulty == 1":
        raise ValueError("expected the audited difficulty-one public document branch")
    function.body = [
        *function.body[:boundary],
        *difficulty_one.body,
        *_return("visible_files"),
    ]
    dependencies = ("render_json", "select_fixture_variant", "service_config_variants")
    return _run(
        function, [definitions[name] for name in dependencies], "service_config_reconciliation"
    )


def _return(name: str) -> list[ast.stmt]:
    return [ast.Return(value=ast.Name(id=name, ctx=ast.Load()))]


def _run(
    function: ast.FunctionDef, dependencies: list[ast.FunctionDef], scenario: str
) -> dict[str, str]:
    # Pinned AST fragments construct public inputs only. No upstream modules are imported.
    imports = ast.parse("from __future__ import annotations").body
    module = ast.fix_missing_locations(
        ast.Module(body=[*imports, *dependencies, function], type_ignores=[])
    )
    scope: dict[str, object] = {
        "csv": csv,
        "io": io,
        "json": json,
        "deepcopy": deepcopy,
        "dedent": dedent,
    }
    exec(compile(module, "<audited public SWG generation>", "exec"), scope)
    generate = cast(
        Callable[[random.Random, SimpleNamespace], dict[str, str]], scope[function.name]
    )
    return generate(
        random.Random(f"{_SEED}:{scenario}"),
        SimpleNamespace(seed=_SEED, difficulty=_DIFFICULTY),
    )


def _write_fixture(
    root: Path,
    family: str,
    scenario: str,
    expected_paths: tuple[str, ...],
    public: dict[str, str],
    source: str,
    source_digest: str,
) -> None:
    if set(public) != set(expected_paths):
        raise ValueError("generation produced files outside the approved visible set")
    assets: list[dict[str, object]] = []
    for name in sorted(public):
        data = public[name].encode("utf-8")
        path = root / "visible" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        assets.append({"path": name, "size": len(data), "sha256": sha256(data).hexdigest()})
    manifest = {
        "schema_version": 2,
        "record_kind": "swg-visible-task",
        "source_repository": REPOSITORY,
        "source_revision": REVISION,
        "source_file": _GENERATOR_DIRECTORY + source,
        "source_sha256": source_digest,
        "family": family,
        "scenario": scenario,
        "seed": _SEED,
        "difficulty": _DIFFICULTY,
        "assets": assets,
    }
    (root / "manifest.json").write_bytes(
        json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode("utf-8")
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--source", type=Path, required=True, help="audited generator source directory"
    )
    parser.add_argument("--output", type=Path, required=True, help="new output directory")
    args = parser.parse_args()
    args.output.mkdir(parents=True)
    _write_fixture(
        args.output / "tabular",
        "tabular",
        "supplier_restock_summary",
        ("data/inventory.csv", "data/restocks.csv", "data/warehouse_aliases.json"),
        _tabular(args.source / "tabular_scenarios.py"),
        "tabular_scenarios.py",
        _TABULAR,
    )
    _write_fixture(
        args.output / "retrieval",
        "retrieval_workspace",
        "service_config_reconciliation",
        ("config/service_config.json", "specs/runtime_contract.md"),
        _retrieval(args.source / "retrieval_workspace_scenarios.py"),
        "retrieval_workspace_scenarios.py",
        _RETRIEVAL,
    )


if __name__ == "__main__":
    main()
