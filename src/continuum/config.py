import tomllib
from pathlib import Path
from typing import Annotated, Literal

from pydantic import Field, ValidationError, field_validator

from .core.errors import ConfigError
from .core.models import VersionedRecord, strict_integer


class RunConfig(VersionedRecord):
    backend: Literal["logical", "workspace"] = "workspace"
    fixture: Literal["report-repair-v1"] = "report-repair-v1"
    repeats: Annotated[int, Field(ge=2, le=32)] = 2
    max_actions: Annotated[int, Field(ge=2, le=64)] = 3
    external_effects: Literal["fixture_only"] = "fixture_only"
    max_model_calls: Literal[0] = 0
    max_cost_microusd: Literal[0] = 0

    @field_validator("max_model_calls", "max_cost_microusd", mode="before")
    @classmethod
    def strict_limit(cls, value: object) -> int:
        return strict_integer(value)


def load_config(
    path: Path | None = None,
    *,
    backend: Literal["logical", "workspace"] | None = None,
    repeats: int | None = None,
) -> RunConfig:
    try:
        values: dict[str, object] = {}
        if path is not None:
            with path.open("rb") as source:
                data = source.read(16_385)
            if len(data) > 16_384:
                raise ConfigError("configuration exceeds 16 KiB")
            values = tomllib.loads(data.decode("utf-8"))
            RunConfig.model_validate(values)
        if backend is not None:
            values["backend"] = backend
        if repeats is not None:
            values["repeats"] = repeats
        return RunConfig.model_validate(values)
    except (OSError, ValueError, ValidationError) as error:
        raise ConfigError("invalid offline configuration") from error
