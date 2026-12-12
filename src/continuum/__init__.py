"""Continuum's offline counterfactual runtime."""

from importlib import import_module
from importlib.metadata import version
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .checkpoints import CheckpointStore, capture, restore
    from .comparison import Arm, create_plan, execute_plan
    from .core.models import Action, CaptureRequest
    from .core.protocols import Environment, Evaluator, Policy, StateBackend
    from .runtime import Session

__all__ = [
    "Action",
    "Arm",
    "CaptureRequest",
    "CheckpointStore",
    "Environment",
    "Evaluator",
    "Policy",
    "Session",
    "StateBackend",
    "capture",
    "create_plan",
    "execute_plan",
    "restore",
]

__version__ = version("continuum-counterfactual")

_EXPORTS = {
    "Action": ".core.models",
    "Arm": ".comparison",
    "CaptureRequest": ".core.models",
    "CheckpointStore": ".checkpoints",
    "Environment": ".core.protocols",
    "Evaluator": ".core.protocols",
    "Policy": ".core.protocols",
    "Session": ".runtime",
    "StateBackend": ".core.protocols",
    "capture": ".checkpoints",
    "create_plan": ".comparison",
    "execute_plan": ".comparison",
    "restore": ".checkpoints",
}


def __getattr__(name: str) -> object:
    if (module_name := _EXPORTS.get(name)) is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    value: object = getattr(import_module(module_name, __name__), name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(set(globals()) | _EXPORTS.keys())
