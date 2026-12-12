"""Version-gated access to optional SDK modules."""

from importlib import import_module
from importlib.metadata import PackageNotFoundError, version
from types import ModuleType

from ..core.errors import CapabilityError

INSPECT_VERSION = "0.3.167"
VERIFIERS_VERSION = "0.1.4"


def require_sdk(distribution: str, expected: str, extra: str) -> None:
    try:
        actual = version(distribution)
    except PackageNotFoundError as error:
        raise CapabilityError(f"install the {extra} extra to use {distribution}") from error
    if actual != expected:
        raise CapabilityError(f"{distribution} {actual} is outside the tested release {expected}")


def sdk_module(name: str) -> ModuleType:
    try:
        return import_module(name)
    except ImportError as error:
        raise CapabilityError(f"optional SDK module {name} could not be loaded") from error
