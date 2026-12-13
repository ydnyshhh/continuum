"""Run or audit an installed, offline native harness fixture."""

import argparse
import os
import subprocess
import sys
from pathlib import Path
from typing import cast

from ..core.canonical import encode, json_bytes
from ..core.errors import CapabilityError, ContinuumError
from ._profiles import (
    NativeHarness,
    check_native_binary,
    host_environment,
    native_host_blockers,
    native_profile,
)

_HARNESSES = ("codex-app-server", "claude-code")


def _run(
    harness: NativeHarness, binary: Path, output: Path, *, isolated: bool, workspace_probe: bool
) -> None:
    if sys.platform != "linux":
        raise CapabilityError("the native fixture runner requires Linux user namespaces")
    blockers = native_host_blockers(harness)
    if blockers:
        raise CapabilityError("native runner prerequisites missing: " + ", ".join(blockers))
    if isolated:
        if workspace_probe:
            from ._claude_workspace import run
        elif harness == "codex-app-server":
            from ._codex import run
        else:
            from ._claude import run
        run(binary, output)
        return
    if os.getuid() == 0:
        raise CapabilityError("run the fixture from an unprivileged Linux account")
    binary = binary.resolve(strict=True)
    check_native_binary(native_profile(harness), binary)
    entrypoint = ("probe-claude-workspace",) if workspace_probe else ("run", harness)
    subprocess.run(
        (
            "unshare",
            "--user",
            "--map-root-user",
            "--mount",
            "--net",
            "--pid",
            "--fork",
            "--kill-child",
            sys.executable,
            "-I",
            "-m",
            "continuum.native_harnesses",
            *entrypoint,
            "--binary",
            str(binary),
            "--output",
            str(output.absolute()),
            "--isolated-entry",
        ),
        env=host_environment(),
        check=True,
        timeout=150,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    capabilities = commands.add_parser("capabilities", help="show the verified profile")
    capabilities.add_argument("harness", choices=_HARNESSES)
    capabilities.add_argument("--version")
    capabilities.add_argument("--binary", type=Path)
    fixture = commands.add_parser("run", help="exercise the isolated canned fixture")
    fixture.add_argument("harness", choices=_HARNESSES)
    fixture.add_argument("--binary", type=Path, required=True)
    fixture.add_argument("--output", type=Path, required=True)
    fixture.add_argument("--isolated-entry", action="store_true", help=argparse.SUPPRESS)
    probe = commands.add_parser(
        "probe-claude-workspace", help="run the separate disposable Claude Read experiment"
    )
    probe.set_defaults(harness="claude-code")
    probe.add_argument("--binary", type=Path, required=True)
    probe.add_argument("--output", type=Path, required=True)
    probe.add_argument("--isolated-entry", action="store_true", help=argparse.SUPPRESS)
    audit = commands.add_parser("audit", help="verify a retained fixture bundle without a binary")
    audit.add_argument("harness", choices=_HARNESSES)
    audit.add_argument("--input", type=Path, required=True)
    args = parser.parse_args(argv)
    harness = cast(NativeHarness, args.harness)
    try:
        if args.command == "capabilities":
            profile = native_profile(harness, args.version)
            if args.binary is not None:
                check_native_binary(profile, args.binary)
            sys.stdout.buffer.write(
                json_bytes(
                    {
                        "profile": profile.model_dump(mode="json"),
                        "host_blockers": native_host_blockers(harness),
                        "binary_digest_checked": args.binary is not None,
                    }
                )
                + b"\n"
            )
        elif args.command in ("run", "probe-claude-workspace"):
            _run(
                harness,
                args.binary,
                args.output,
                isolated=args.isolated_entry,
                workspace_probe=args.command == "probe-claude-workspace",
            )
        else:
            from ._evidence import audit_native_bundle

            sys.stdout.buffer.write(encode(audit_native_bundle(harness, args.input)) + b"\n")
    except (ContinuumError, OSError, subprocess.SubprocessError) as error:
        print(f"native harness: {error}", file=sys.stderr)
        return 1
    return 0


def legacy_main(harness: NativeHarness) -> None:
    """Preserve the original fixture scripts' user-facing arguments."""
    parser = argparse.ArgumentParser(description=__doc__)
    binary_option = "--codex-bin" if harness == "codex-app-server" else "--claude-bin"
    parser.add_argument(binary_option, dest="binary", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    raise SystemExit(main(["run", harness, "--binary", args.binary, "--output", args.output]))


if __name__ == "__main__":
    raise SystemExit(main())
