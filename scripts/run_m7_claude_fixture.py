"""Compatibility entry point for the isolated claude-code fixture."""

from continuum.native_harnesses.__main__ import legacy_main

if __name__ == "__main__":
    legacy_main("claude-code")
