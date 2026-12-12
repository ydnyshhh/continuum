"""Continuum's offline counterfactual runtime."""

from importlib.metadata import version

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
