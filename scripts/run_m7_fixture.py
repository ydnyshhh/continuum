"""Compatibility entry point for the isolated codex-app-server fixture."""

from continuum.native_harnesses.__main__ import legacy_main

if __name__ == "__main__":
    legacy_main("codex-app-server")
