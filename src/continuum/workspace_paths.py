"""Portable relative workspace paths shared across storage profiles."""

import re
import unicodedata

from .core.errors import IsolationError

_DEVICE = re.compile(r"^(?:CON|PRN|AUX|NUL|CONIN\$|CONOUT\$|CLOCK\$|(?:COM|LPT)[0-9¹²³])$")
_SHORT_ALIAS = re.compile(r"^[^ .]{1,6}~[0-9]+(?:\.[^ .]{1,3})?$")


def portable_path_key(relative: str) -> str:
    parts = relative.split("/")
    if len(relative) > 240 or len(parts) > 24:
        raise IsolationError("workspace path exceeds the portable limit")
    for part in parts:
        stem = part.split(".", 1)[0].rstrip(" ").upper()
        if (
            not part
            or part[-1] in " ."
            or _DEVICE.fullmatch(stem)
            or _SHORT_ALIAS.fullmatch(part)
            or any(c in '\\<>:"|?*' or ord(c) < 32 or 0xD800 <= ord(c) <= 0xDFFF for c in part)
            or len(part.encode("utf-8")) > 200
        ):
            raise IsolationError("workspace contains a nonportable path")
    return unicodedata.normalize("NFC", relative.upper().casefold())
