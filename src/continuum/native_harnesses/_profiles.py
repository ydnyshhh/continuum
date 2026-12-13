"""Compatibility contracts for the pinned, isolated native evidence runners."""

import os
import platform
import shutil
import stat
from hashlib import file_digest
from pathlib import Path
from typing import Literal

from ..core.errors import CapabilityError
from ..core.models import Digest, VersionedRecord
from ..native import CLAUDE_VERSION, CODEX_VERSION

NativeHarness = Literal["codex-app-server", "claude-code"]
NativeFeature = Literal[
    "observation",
    "session_fork",
    "paired_workspace",
    "active_interruption",
    "compaction",
    "action_replacement",
    "controlled_tools",
]
NativeTier = Literal["T0", "T1", "T2"]
_HOST_PATH = "/usr/sbin:/usr/bin:/sbin:/bin"


def host_environment() -> dict[str, str]:
    """The namespace launcher and Linux system helpers need no ambient configuration."""
    return {"PATH": _HOST_PATH, "LANG": "C", "LC_ALL": "C"}


class NativeProfile(VersionedRecord):
    """Checked capabilities of one exact binary and controlled execution profile."""

    harness: NativeHarness
    cli_version: str
    binary_digest: Digest
    binary_size: int
    platform: Literal["linux-amd64"] = "linux-amd64"
    scope: Literal["private-canned-fixture"] = "private-canned-fixture"
    maximum_tier: NativeTier
    features: tuple[NativeFeature, ...]
    command_version: str

    def require(self, *features: NativeFeature) -> None:
        for feature in features:
            if feature not in self.features:
                raise CapabilityError(
                    f"{self.harness} {self.cli_version} does not support {feature}"
                )


_CODEX = NativeProfile(
    harness="codex-app-server",
    cli_version=CODEX_VERSION,
    binary_digest="sha256:a2a05dafaa1acb002a45eaec0a462de5b13694fcfcd7bc43305f14781ce7be14",
    binary_size=310730800,
    maximum_tier="T2",
    features=("observation", "session_fork", "paired_workspace"),
    command_version=f"codex-cli {CODEX_VERSION}",
)
_CLAUDE = NativeProfile(
    harness="claude-code",
    cli_version=CLAUDE_VERSION,
    binary_digest="sha256:bfcf0ae2dbf94b2b6a106074aabf3938b9a10889c3b678e4cb5a00c03274d5d5",
    binary_size=330946864,
    maximum_tier="T1",
    features=("observation", "session_fork"),
    command_version=f"{CLAUDE_VERSION} (Claude Code)",
)
_PROFILES = {_CODEX.harness: _CODEX, _CLAUDE.harness: _CLAUDE}


def native_profile(harness: NativeHarness, cli_version: str | None = None) -> NativeProfile:
    """Resolve the supported profile. An unknown version fails closed for every tier."""
    profile = _PROFILES.get(harness)
    if profile is None:
        raise CapabilityError("unknown native harness")
    if cli_version is not None and cli_version != profile.cli_version:
        raise CapabilityError(f"{harness} requires pinned CLI version {profile.cli_version}")
    return profile


def check_native_binary(profile: NativeProfile, path: Path) -> None:
    """Verify a provisioned executable by size and SHA-256 without running it."""
    try:
        info = path.stat()
        if stat.S_ISREG(info.st_mode) and info.st_size == profile.binary_size:
            with path.open("rb") as stream:
                if "sha256:" + file_digest(stream, "sha256").hexdigest() == profile.binary_digest:
                    return
    except OSError as error:
        raise CapabilityError("could not read the pinned native executable") from error
    raise CapabilityError(f"{profile.harness} requires the exact pinned Linux AMD64 executable")


def native_host_blockers(harness: NativeHarness) -> tuple[str, ...]:
    """Check static prerequisites without launching a vendor process or a sandbox."""
    if platform.system() != "Linux" or platform.machine() != "x86_64":
        return ("linux-amd64-required",)
    required = ("unshare", "ip", "mount", "umount")
    if harness == "claude-code":
        required += ("ldd",)
    missing = tuple(
        f"missing-{tool}" for tool in required if shutil.which(tool, path=_HOST_PATH) is None
    )
    if not os.access("/usr/sbin/chroot", os.X_OK):
        missing += ("missing-chroot",)
    return missing
