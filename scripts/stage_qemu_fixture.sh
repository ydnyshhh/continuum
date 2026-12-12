#!/usr/bin/env bash
# Download and verify stock Ubuntu archives without installing host packages.
set -euo pipefail

if [[ $# -ne 1 ]]; then
    echo 'usage: bash scripts/stage_qemu_fixture.sh NEW_DIRECTORY' >&2
    exit 2
fi
repo=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
lock="$repo/docs/architecture/evidence/m13/qemu-package-lock.tsv"
umask 077
mkdir -- "$1"
stage=$(cd -- "$1" && pwd)
mkdir -- "$stage/debs" "$stage/toolchain"
cd -- "$stage/debs"
mapfile -t packages < <(cut -f 1 "$lock")
apt-get download "${packages[@]}"
awk -F '\t' '{print $3 "  " $2}' "$lock" | sha256sum --check --strict
while IFS=$'\t' read -r package archive checksum; do
    dpkg-deb -x "./$archive" "$stage/toolchain"
done < "$lock"
printf 'QEMU fixture root: %s/toolchain/usr\n' "$stage"
