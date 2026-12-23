#!/usr/bin/env python3
"""Check the lock files and the build of the crates that the next publish sends to crates.io.

`.cargo/config.toml` sets a minimum publish age. The release jobs in
`.github/workflows/release-plz.yml` set `CARGO_RESOLVER_INCOMPATIBLE_PUBLISH_AGE=allow`, so that a
crate can publish right after a workspace crate that it depends on. The override applies to every
crate that Cargo resolves, so this script checks the third-party versions that it lets in.

release-plz publishes the crates whose version is not on crates.io yet. The script packages only
those crates, with the override, in one `cargo package` call. The other workspace crates then
resolve from crates.io, as they do in `cargo publish`. The script reads the `Cargo.lock` in each
`.crate` file. A third-party entry that the workspace `Cargo.lock` does not have got a new resolve.
The script fails when such an entry is younger than the minimum publish age, or when it does not
come from crates.io. It prints the older entries as a notice.

When the lock files are good, the script packages the same crates again and builds each package. A
crate can compile in the workspace and fail here, because the crates.io copy of a workspace crate
can be different from the copy in the tree. Without this build, `cargo publish` finds the fault
after it published some of the crates. The build comes after the age check, because it runs the
build scripts of the third-party versions.

Usage:
    python3 scripts/check-release-locks.py
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import tarfile
import tomllib
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

CRATES_IO = "registry+https://github.com/rust-lang/crates.io-index"
INDEX = "https://index.crates.io"
UNITS = {"minute": 60, "hour": 3600, "day": 86400, "week": 604800}


def lock_entries(text: str) -> set[tuple[str, str, str | None]]:
    """Return the (name, version, source) of each package in a Cargo.lock text."""
    data = tomllib.loads(text)
    return {(p["name"], p["version"], p.get("source")) for p in data.get("package", [])}


def min_age(root: Path) -> timedelta:
    """Return `registry.global-min-publish-age` from `.cargo/config.toml`."""
    config = tomllib.loads((root / ".cargo" / "config.toml").read_text())
    value = config["registry"]["global-min-publish-age"]
    match = re.fullmatch(r"\s*(\d+)\s*(minute|hour|day|week)s?\s*", value)
    if match is None:
        raise SystemExit(f"cannot read global-min-publish-age {value!r}")
    return timedelta(seconds=int(match.group(1)) * UNITS[match.group(2)])


def index_versions(name: str) -> dict[str, dict]:
    """Return the crates.io sparse index rows of a crate, by version. A new crate has none."""
    lower = name.lower()
    if len(lower) <= 2:
        path = f"{len(lower)}/{lower}"
    elif len(lower) == 3:
        path = f"3/{lower[0]}/{lower}"
    else:
        path = f"{lower[:2]}/{lower[2:4]}/{lower}"
    headers = {"User-Agent": "check-release-locks"}
    request = urllib.request.Request(f"{INDEX}/{path}", headers=headers)
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            text = response.read().decode()
    except urllib.error.HTTPError as error:
        if error.code == 404:
            return {}
        raise
    rows = (json.loads(line) for line in text.splitlines() if line.strip())
    return {row["vers"]: row for row in rows}


def main() -> int:
    root = Path(__file__).resolve().parent.parent
    metadata = json.loads(
        subprocess.run(
            ["cargo", "metadata", "--no-deps", "--format-version", "1", "--locked"],
            cwd=root,
            check=True,
            capture_output=True,
            text=True,
        ).stdout
    )
    members = {p["name"] for p in metadata["packages"]}
    # `publish` is null when the crate can go to any registry, and [] when `publish = false`.
    publishable = sorted(
        (p["name"], p["version"]) for p in metadata["packages"] if p["publish"] != []
    )
    pending = [(n, v) for n, v in publishable if v not in index_versions(n)]
    if not pending:
        print(f"ok: all {len(publishable)} publishable crates are on crates.io; nothing to check")
        return 0
    print("crates to publish: " + ", ".join(f"{n} {v}" for n, v in pending))

    # Without a `-p`, `cargo package` packages the default members, so the list must not be empty.
    env = dict(os.environ, CARGO_RESOLVER_INCOMPATIBLE_PUBLISH_AGE="allow")
    args = ["cargo", "package", "--locked"]
    for name, _ in pending:
        args += ["-p", name]
    # This call only makes the lock files. The build must wait for the age check below.
    subprocess.run([*args, "--no-verify"], cwd=root, env=env, check=True)

    target = Path(metadata["target_directory"])
    workspace = lock_entries((root / "Cargo.lock").read_text())
    added: dict[tuple[str, str, str | None], list[str]] = {}
    failures = []
    for name, version in pending:
        crate = target / "package" / f"{name}-{version}.crate"
        with tarfile.open(crate, "r:gz") as archive:
            try:
                member = archive.extractfile(f"{name}-{version}/Cargo.lock")
            except KeyError:
                member = None
            if member is None:
                failures.append(f"{crate.name}: no Cargo.lock in the package")
                continue
            packaged = lock_entries(member.read().decode())
        for entry in packaged - workspace:
            if entry[0] not in members:
                added.setdefault(entry, []).append(crate.name)

    age = min_age(root)
    now = datetime.now(timezone.utc)
    notices = []
    for (name, version, source), crates in sorted(added.items(), key=str):
        where = f"{name} {version} (in {', '.join(crates)})"
        if source != CRATES_IO:
            failures.append(f"{where}: source {source} is not crates.io")
            continue
        row = index_versions(name).get(version)
        if row is None:
            failures.append(f"{where}: not in the crates.io index")
            continue
        # The index has no `pubtime` for versions from before crates.io added the field. Those
        # versions are years old.
        pubtime = row.get("pubtime")
        published = datetime.fromisoformat(pubtime.replace("Z", "+00:00")) if pubtime else None
        if published is not None and now - published < age:
            failures.append(f"{where}: published {pubtime}, younger than {age.days} days")
        else:
            notices.append(f"{where}: published {pubtime or 'before pubtime'}")

    if notices:
        print("notice: these third-party versions are not in the workspace Cargo.lock. They are")
        print("older than the minimum publish age, so the age rule allows them too:")
        for line in notices:
            print(f"  {line}")
    if failures:
        print(
            "The publish-age override would let in these third-party versions. Update the"
            " workspace Cargo.lock or release the workspace crate whose crates.io copy needs them:",
            file=sys.stderr,
        )
        for line in failures:
            print(f"  {line}", file=sys.stderr)
        return 1
    print(f"ok: {len(pending)} packaged locks add no young third-party version", flush=True)

    if subprocess.run(args, cwd=root, env=env, check=False).returncode != 0:
        print(
            "A package does not build with the workspace crates that are on crates.io, so"
            " `cargo publish` would stop. Release the workspace crate that the build needs, or"
            " remove the dependency on it.",
            file=sys.stderr,
        )
        return 1
    print(f"ok: {len(pending)} packages build with the workspace crates that are on crates.io")
    return 0


if __name__ == "__main__":
    sys.exit(main())
