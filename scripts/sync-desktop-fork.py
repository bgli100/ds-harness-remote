#!/usr/bin/env python3
"""Refresh a locally managed Desktop from a GitHub release branch."""

import argparse
import json
from pathlib import Path
import re
import subprocess
import tempfile


BUNDLES = (
    ("client.github.js", "client.js"),
    ("index.js", "index.js"),
)


def git(*args, cwd=None):
    return subprocess.check_output(
        ["git", *args], cwd=cwd, timeout=90, stdin=subprocess.DEVNULL
    )


def synchronize(config):
    repository = config["repository"]
    if not re.fullmatch(r"[A-Za-z0-9-]+/[A-Za-z0-9_.-]+", repository):
        raise ValueError("repository must be a GitHub owner/repository")
    ref = "refs/heads/" + config["branch"]
    git("check-ref-format", ref)

    destination = Path(config["destination"])
    cache = Path(config["cache"])
    if not destination.is_absolute() or not cache.is_absolute():
        raise ValueError("destination and cache must be absolute paths")
    if not (destination / "desktop-hot-reload").is_file():
        raise ValueError("destination must contain the Desktop opt-in marker")
    if not (cache / "HEAD").is_file():
        git("init", "--bare", "--quiet", str(cache))
    git(
        "fetch", "--quiet", "--no-tags", "--depth=1",
        f"https://github.com/{repository}.git", ref, cwd=cache,
    )
    commit = git("rev-parse", "--verify", "FETCH_HEAD^{commit}", cwd=cache).decode().strip()

    # Fetch both blobs before touching the installation. Install the Desktop
    # entry last so its file watcher observes the completed update.
    with tempfile.TemporaryDirectory(prefix=".desktop-fork-", dir=destination) as tmp:
        pending = []
        changed = False
        for source, name in BUNDLES:
            data = git("show", f"{commit}:packages/plugin/dist/{source}", cwd=cache)
            if not data:
                raise ValueError(f"{source} is empty in the release")
            target = destination / name
            changed |= not target.is_file() or target.read_bytes() != data
            staged = Path(tmp) / name
            staged.write_bytes(data)
            staged.chmod(0o644)
            pending.append((staged, target))
        if changed:
            for staged, target in pending:
                staged.replace(target)
    if changed:
        print(f"Installed Desktop release {commit[:12]}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", type=Path, help="path to the local JSON configuration")
    with parser.parse_args().config.open(encoding="utf-8") as config_file:
        synchronize(json.load(config_file))
