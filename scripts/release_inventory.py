"""Write the installed Python distribution and notice inventory for an offline build."""

import argparse
import hashlib
import json
import re
from importlib.metadata import distributions
from pathlib import Path


def installed_inventory() -> list[dict[str, object]]:
    rows: list[dict[str, object]] = []
    for distribution in distributions():
        metadata = distribution.metadata
        name = metadata["Name"]
        key = re.sub(r"[-_.]+", "-", name).lower()
        notices = {}
        for file in distribution.files or ():
            if file.name.lower().startswith(("license", "licence", "notice", "copying")):
                path = file.locate()
                if path.is_file():
                    notices[file.as_posix()] = hashlib.sha256(path.read_bytes()).hexdigest()
        rows.append(
            {
                "name": key,
                "version": distribution.version,
                "requirements": sorted(distribution.requires or ()),
                "license_expression": metadata.get("License-Expression"),
                "license_metadata": metadata.get("License"),
                "license_classifiers": sorted(
                    value
                    for value in metadata.get_all("Classifier", ())
                    if value.startswith("License ::")
                ),
                "notice_files_sha256": notices,
            }
        )
    return sorted(rows, key=lambda row: str(row["name"]))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    with parser.parse_args().output.open("x", encoding="utf-8", newline="\n") as output:
        json.dump(installed_inventory(), output, indent=2, sort_keys=True)
        output.write("\n")
