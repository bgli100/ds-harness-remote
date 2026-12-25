#!/usr/bin/env python3
"""Refresh a locally managed Desktop from a GitHub release branch."""

import argparse
import hashlib
import json
from pathlib import Path
import re
import tempfile
from urllib.parse import quote
from urllib.request import Request, urlopen


BUNDLES = {
    "packages/plugin/dist/client.github.js": "client.js",
    "packages/plugin/dist/index.js": "index.js",
}


def read_github(url, media_type="application/vnd.github+json"):
    headers = {"Accept": media_type, "User-Agent": "DSH-Desktop-Fork-Updater"}
    with urlopen(Request(url, headers=headers), timeout=30) as response:
        return response.read()


def blob_id(data):
    # Use Git's object format to check that the bytes match the published tree.
    return hashlib.sha1(f"blob {len(data)}\0".encode() + data).hexdigest()


def matches(destination, assets):
    for name in BUNDLES.values():
        path = destination / name
        if not path.is_file() or blob_id(path.read_bytes()) != assets.get(name):
            return False
    return True


def synchronize(config):
    repository = config["repository"]
    if not re.fullmatch(r"[A-Za-z0-9-]+/[A-Za-z0-9_.-]+", repository):
        raise ValueError("repository must be a GitHub owner/repository")
    branch = quote(config["branch"], safe="/")
    destination = Path(config["destination"])
    cache = Path(config["cache"])
    if not destination.is_absolute() or not cache.is_absolute():
        raise ValueError("destination and cache must be absolute paths")
    if not (destination / "desktop-hot-reload").is_file():
        raise ValueError("destination must contain the Desktop opt-in marker")

    base = f"https://api.github.com/repos/{repository}"
    commit = json.loads(read_github(f"{base}/git/ref/heads/{branch}"))["object"]["sha"]
    if not re.fullmatch(r"[0-9a-f]{40}", commit):
        raise ValueError("GitHub did not return a commit ID")
    cache.mkdir(parents=True, exist_ok=True)
    receipt = cache / "installed.json"
    if receipt.is_file():
        installed = json.loads(receipt.read_text(encoding="utf-8"))
        if installed.get("commit") == commit and matches(destination, installed.get("assets", {})):
            return

    tree = json.loads(read_github(f"{base}/git/trees/{commit}?recursive=1"))
    assets = {BUNDLES[item["path"]]: item["sha"] for item in tree["tree"]
              if item["type"] == "blob" and item["path"] in BUNDLES}
    if len(assets) != len(BUNDLES):
        raise ValueError("The release tree does not contain both Desktop bundles")

    if not matches(destination, assets):
        # Download and verify both files before changing the installation.
        # Replace the Node bundle last so its watcher sees the finished update.
        with tempfile.TemporaryDirectory(prefix=".desktop-fork-", dir=destination) as tmp:
            for source, name in BUNDLES.items():
                data = read_github(f"{base}/contents/{source}?ref={commit}", "application/vnd.github.raw+json")
                if blob_id(data) != assets[name]:
                    raise ValueError(f"GitHub content did not match the release tree: {name}")
                target = Path(tmp) / name
                target.write_bytes(data)
                target.chmod(0o644)
            for name in BUNDLES.values():
                (Path(tmp) / name).replace(destination / name)
        print(f"Installed Desktop release {commit[:12]}")
    with tempfile.NamedTemporaryFile(mode="w", dir=cache, delete=False, encoding="utf-8") as staged:
        json.dump({"commit": commit, "assets": assets}, staged)
    Path(staged.name).replace(receipt)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", type=Path, help="path to the local JSON configuration")
    with parser.parse_args().config.open(encoding="utf-8") as config_file:
        synchronize(json.load(config_file))
