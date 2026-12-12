"""Canonical records and logical invariants for the inventory composite cut."""

from graphlib import CycleError, TopologicalSorter
from typing import Annotated, Literal, Self

from pydantic import Field, StringConstraints, model_validator

from ..artifacts import ArtifactRef
from ..core.errors import ArtifactIntegrityError
from ..core.models import Digest, Record, VersionedRecord

PLAYWRIGHT_VERSION = "1.56.0"
CHROMIUM_VERSION = "141.0.7390.37"
QUEUE_LIMIT = 4
JOB_LIMIT = 64
MAX_STOCK = 99
APP_PATH = "/inventory"
Namespace = Annotated[str, StringConstraints(pattern=r"^[0-9a-f]{32}$")]
Label = Annotated[str, StringConstraints(max_length=64)]
Generation = Annotated[int, Field(ge=0, le=1_000_000)]
Units = Annotated[int, Field(ge=0, le=MAX_STOCK)]
JobNumber = Annotated[int, Field(ge=1, le=JOB_LIMIT)]
ParticipantName = Literal["database", "queue", "browser"]
DEPENDENCIES: dict[ParticipantName, tuple[ParticipantName, ...]] = {
    "database": (),
    "queue": ("database",),
    "browser": ("database", "queue"),
}


def participant_order(
    dependencies: dict[ParticipantName, tuple[ParticipantName, ...]],
) -> tuple[ParticipantName, ...]:
    if any(edge not in dependencies for edges in dependencies.values() for edge in edges):
        raise ArtifactIntegrityError("missing composite participant dependency")
    try:
        return tuple(TopologicalSorter(dependencies).static_order())
    except CycleError as error:
        raise ArtifactIntegrityError("cyclic composite participant dependencies") from error


PARTICIPANTS = participant_order(DEPENDENCIES)


class Epoch(Record):
    source: Namespace
    generation: Generation


class Reservation(Record):
    serial: JobNumber
    quantity: Annotated[int, Field(ge=1, le=MAX_STOCK)]


class Inventory(Record):
    title: Annotated[str, StringConstraints(min_length=1, max_length=64)]
    stock: Units
    reserved: Units
    completed: Annotated[tuple[Reservation, ...], Field(max_length=JOB_LIMIT)]

    @model_validator(mode="after")
    def valid_inventory(self) -> Self:
        completed_units = sum(job.quantity for job in self.completed)
        if self.reserved > self.stock or self.reserved != completed_units:
            raise ValueError("inventory reservations do not match completed work")
        return self


class Queue(Record):
    next_serial: Annotated[int, Field(ge=1, le=JOB_LIMIT + 1)]
    pending: Annotated[tuple[Reservation, ...], Field(max_length=QUEUE_LIMIT)]


class VisibleInventory(Record):
    generation: Generation
    title: Label
    available: Units
    pending: Annotated[int, Field(ge=0, le=QUEUE_LIMIT)]


class BrowserProfile(Record):
    cookie: Literal["fixture-blue", "fixture-green"]
    preference: Literal["list", "compact"]


class AppState(Record):
    page: Literal["/inventory"]
    panel: Literal["details", "reservations"]
    draft: Label
    quantity: Annotated[str, StringConstraints(pattern=r"^(?:[1-9][0-9]?)?$")]


class BrowserState(Record):
    profile: BrowserProfile
    app: AppState
    visible: VisibleInventory


class BrowserBuild(Record):
    app_digest: Digest
    fixture_digest: Digest
    playwright: Annotated[str, StringConstraints(max_length=32)]
    chromium: Annotated[str, StringConstraints(max_length=32)]
    viewport: tuple[Literal[1024], Literal[768]] = (1024, 768)
    locale: Literal["en-US"] = "en-US"
    timezone: Literal["UTC"] = "UTC"


class DatabaseFragment(VersionedRecord):
    epoch: Epoch
    state: Inventory


class QueueFragment(VersionedRecord):
    epoch: Epoch
    state: Queue


class BrowserFragment(VersionedRecord):
    epoch: Epoch
    state: BrowserState


type Fragment = DatabaseFragment | QueueFragment | BrowserFragment


class ParticipantRef(Record):
    name: ParticipantName
    artifact: ArtifactRef
    dependencies: tuple[Digest, ...]


class CutManifest(VersionedRecord):
    kind: Literal["continuum.inventory-composite-cut"] = "continuum.inventory-composite-cut"
    epoch: Epoch
    build: BrowserBuild
    participants: tuple[ParticipantRef, ...]

    @model_validator(mode="after")
    def exact_graph(self) -> Self:
        if tuple(ref.name for ref in self.participants) != PARTICIPANTS:
            raise ValueError("composite cut has missing, extra, or unordered participants")
        entries = {ref.name: ref.artifact.digest for ref in self.participants}
        if len(set(entries.values())) != len(entries):
            raise ValueError("composite participant references must be distinct")
        for ref in self.participants:
            if ref.dependencies != tuple(entries[parent] for parent in DEPENDENCIES[ref.name]):
                raise ValueError("composite dependency reference does not match the manifest")
        return self


def visible_inventory(generation: int, db: Inventory, queue: Queue) -> VisibleInventory:
    return VisibleInventory(
        generation=generation,
        title=db.title,
        available=db.stock - db.reserved,
        pending=len(queue.pending),
    )


def validate_causal_state(db: Inventory, queue: Queue) -> None:
    if tuple(job.serial for job in (*db.completed, *queue.pending)) != tuple(
        range(1, queue.next_serial)
    ):
        raise ArtifactIntegrityError("completed and pending reservation sequences do not join")
    if db.reserved + sum(job.quantity for job in queue.pending) > db.stock:
        raise ArtifactIntegrityError("pending reservations overcommit the inventory")
