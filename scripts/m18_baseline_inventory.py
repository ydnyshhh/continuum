"""Inventory public contracts and static imports at the frozen M18 baseline."""

import argparse
import ast
import json
import subprocess
import tomllib
from importlib.util import resolve_name
from pathlib import Path, PurePosixPath

BASELINE = "510972e5979554cb5fd16a939d620c37ddcbc926"
ROOT = Path(__file__).resolve().parents[1]
SOURCE_PREFIX = "src/continuum/"


def git(*args: str) -> str:
    return subprocess.check_output(["git", *args], cwd=ROOT).decode("utf-8")


def read_source(path: str) -> str:
    return git("show", f"{BASELINE}:{path}")


def module_name(path: str) -> str:
    package = PurePosixPath(path).relative_to("src").with_suffix("")
    return ".".join(part for part in package.parts if part != "__init__")


def module_imports(
    tree: ast.Module, package: str, modules: set[str]
) -> tuple[list[str], list[str]]:
    internal: set[str] = set()
    external: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imports = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom):
            base = node.module or ""
            if node.level:
                base = resolve_name("." * node.level + base, package)
            imports = [base]
            imports.extend(f"{base}.{alias.name}" for alias in node.names)
        else:
            continue
        for name in imports:
            if name in modules:
                internal.add(name)
            elif name.partition(".")[0] != "continuum":
                external.add(name.partition(".")[0])
    return sorted(internal), sorted(external)


def exported_names(tree: ast.Module) -> list[str]:
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(
            isinstance(target, ast.Name) and target.id == "__all__" for target in node.targets
        ):
            return list(ast.literal_eval(node.value))
    raise ValueError("Missing facade __all__")


def class_bases(node: ast.ClassDef) -> list[str]:
    return [ast.unparse(base).partition("[")[0] for base in node.bases]


def declarations(trees: dict[str, ast.Module], bases: set[str]) -> list[str]:
    classes = {
        f"{module}.{node.name}": class_bases(node)
        for module, tree in trees.items()
        for node in tree.body
        if isinstance(node, ast.ClassDef)
    }
    matches: set[str] = set()
    while (
        new_matches := {name for name, parents in classes.items() if bases.intersection(parents)}
        - matches
    ):
        matches.update(new_matches)
        bases.update(name.rpartition(".")[2] for name in new_matches)
    return sorted(matches)


def shortest_paths(
    root: str, targets: set[str], graph: dict[str, list[str]]
) -> dict[str, list[str]]:
    paths = {root: [root]}
    frontier = [root]
    while frontier:
        module, *frontier = frontier
        for dependency in graph[module]:
            if dependency not in paths:
                paths[dependency] = [*paths[module], dependency]
                frontier.append(dependency)
    return {target: paths[target] for target in sorted(targets & paths.keys())}


def inventory() -> dict[str, object]:
    paths = git("ls-tree", "-r", "--name-only", BASELINE).splitlines()
    modules = {
        module_name(p): p for p in paths if p.startswith(SOURCE_PREFIX) and p.endswith(".py")
    }
    trees = {
        module: ast.parse(read_source(path), filename=path) for module, path in modules.items()
    }
    graph: dict[str, list[str]] = {}
    import_roots: dict[str, list[str]] = {}
    for module, source in modules.items():
        package = module if source.endswith("/__init__.py") else module.rpartition(".")[0]
        graph[module], import_roots[module] = module_imports(trees[module], package, set(modules))

    fixtures = {
        module for module in modules if any("fixture" in part for part in module.split("."))
    }
    report_dependencies = {
        "continuum.backends.logical",
        "continuum.backends.workspace",
        "continuum.comparison",
        "continuum.core.models",
        "continuum.core.protocols",
        "continuum.evaluation",
        "continuum.runtime",
    }
    tests = [p for p in paths if p.startswith("tests/test_") and p.endswith(".py")]
    adrs = [p for p in paths if p.startswith("docs/architecture/adr/") and p.endswith(".md")]
    records = declarations(trees, {"BaseModel", "RootModel", "Record", "VersionedRecord"})
    protocols = declarations(trees, {"Protocol"})
    project = tomllib.loads(read_source("pyproject.toml"))["project"]
    lock = tomllib.loads(read_source("uv.lock"))
    return {
        "baseline_commit": BASELINE,
        "counts": {
            "tracked_paths": len(paths),
            "architecture_decisions": len(adrs),
            "source_modules": len(modules),
            "test_modules": len(tests),
            "record_classes": len(records),
            "protocol_classes": len(protocols),
        },
        "project": project,
        "root_license_paths": [
            path
            for path in paths
            if "/" not in path and path.upper().startswith(("LICENSE", "COPYING"))
        ],
        "typing_markers": [p for p in paths if p.endswith("/py.typed")],
        "lock": {
            "version": lock["version"],
            "revision": lock["revision"],
            "packages": [
                {
                    "name": package["name"],
                    "version": package["version"],
                    "source": package["source"],
                }
                for package in lock["package"]
            ],
        },
        "public_facade": exported_names(trees["continuum"]),
        "module_entry_points": sorted(m for m in modules if m.endswith(".__main__")),
        "architecture_decisions": adrs,
        "test_modules": tests,
        "record_classes": records,
        "protocol_classes": protocols,
        "modules": modules,
        "static_internal_imports": graph,
        "non_continuum_import_roots": import_roots,
        "report_runtime_paths_from_facade": shortest_paths("continuum", report_dependencies, graph),
        "fixture_module_paths_from_facade": shortest_paths("continuum", fixtures, graph),
        "fixture_module_paths_from_core": {
            module: shortest_paths(module, fixtures, graph)
            for module in modules
            if module.startswith("continuum.core")
        },
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_bytes((json.dumps(inventory(), indent=2, sort_keys=True) + "\n").encode())


if __name__ == "__main__":
    main()
