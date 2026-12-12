"""Conformance of independent v2 domains with the public package contracts."""

import ast
from importlib import import_module
from pathlib import Path

import pytest

_PACKAGE = Path(__file__).parent / "fixtures" / "m19_consumer" / "src"


@pytest.fixture
def consumer(monkeypatch):
    monkeypatch.syspath_prepend(str(_PACKAGE))
    return import_module("m19_consumer.conformance")


def test_both_detached_domains_use_shared_v2_conformance(consumer):
    consumer.verify_domains()


def test_report_alternative_retains_a_distinct_terminal_and_score(consumer):
    report = consumer.report
    state, result = report.apply(
        report.INITIAL_STATE, report.WriteReport(aggregation=report.Aggregation(operation="count"))
    )
    assert result.row.value == 3
    assert state.report == result.row
    assert report.INITIAL_STATE.report is None
    scored = report.evaluate(state)
    assert scored.scalar == 0.0
    assert not scored.success
    assert {metric.name: metric.value for metric in scored.metrics} == {"absolute_unit_error": 9.0}


@pytest.mark.parametrize("domain", ["report", "scheduling"])
def test_domain_modules_import_only_public_continuum_contracts_and_no_sibling(domain):
    tree = ast.parse((_PACKAGE / "m19_consumer" / f"{domain}.py").read_text(encoding="utf-8"))
    public_imports = []
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            assert node.level == 0
            names = [node.module or ""]
        elif isinstance(node, ast.Import):
            names = [alias.name for alias in node.names]
        else:
            continue
        for name in names:
            assert name.partition(".")[0] != "m19_consumer"
            if name.partition(".")[0] == "continuum":
                public_imports.append(name)
    assert public_imports == ["continuum.v2"]
