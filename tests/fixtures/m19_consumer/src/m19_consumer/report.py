"""Synthetic report arithmetic with independently modeled records."""

from typing import Annotated, Literal

from pydantic import Field

from continuum.v2 import (
    DomainPayload,
    EvaluatorDescriptor,
    ImplementationRef,
    MetricDescriptor,
    MetricValue,
    ScalarDescriptor,
    SchemaRef,
    Scored,
    bytes_identity,
)

ACTION_SCHEMA = SchemaRef(namespace="example.report", name="write_report", version=1)
OBSERVATION_SCHEMA = SchemaRef(namespace="example.report", name="report_written", version=1)
STATE_SCHEMA = SchemaRef(namespace="example.report", name="report_state", version=1)


class Aggregation(DomainPayload):
    operation: Literal["count", "sum"]
    column: Literal["quantity"] = "quantity"


class WriteReport(DomainPayload):
    aggregation: Aggregation


class ReportLine(DomainPayload):
    heading: Literal["total_units"] = "total_units"
    value: Annotated[int, Field(ge=0, le=64_000)]


class ReportWritten(DomainPayload):
    row: ReportLine


class ReportState(DomainPayload):
    quantities: Annotated[
        tuple[Annotated[int, Field(ge=1, le=1000)], ...], Field(min_length=1, max_length=64)
    ]
    report: ReportLine | None = None


INITIAL_STATE = ReportState(quantities=(2, 3, 7))
ACTION = WriteReport(aggregation=Aggregation(operation="sum"))
EVALUATOR = EvaluatorDescriptor(
    identity=ImplementationRef(
        implementation=SchemaRef(namespace="example.report", name="score_report", version=1),
        configuration_digest=bytes_identity(b"total_units:exact_match;error:absolute_difference"),
    ),
    scalar=ScalarDescriptor(
        name="exact_match", unit="fraction", direction="maximize", lower=0, upper=1
    ),
    metrics=(
        MetricDescriptor(
            name="absolute_unit_error",
            unit="units",
            direction="minimize",
            lower=0,
            upper=64_000,
            required=True,
        ),
    ),
)


def apply(state: ReportState, action: WriteReport) -> tuple[ReportState, ReportWritten]:
    value = (
        sum(state.quantities) if action.aggregation.operation == "sum" else len(state.quantities)
    )
    report = ReportLine(value=value)
    return ReportState(quantities=state.quantities, report=report), ReportWritten(row=report)


def evaluate(state: ReportState) -> Scored:
    reported = state.report.value if state.report is not None else 0
    error = abs(sum(state.quantities) - reported)
    exact_match = state.report is not None and error == 0
    return Scored(
        scalar=float(exact_match),
        metrics=(MetricValue(name="absolute_unit_error", value=float(error)),),
        success=exact_match,
    )
