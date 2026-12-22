"""Exercise the real kind installer without contacting GitHub or starting a cluster."""

from __future__ import annotations

import hashlib
import os
import re
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "scripts/install-kind.sh"


@pytest.mark.parametrize(
    "cached, browser, api, attempts, success",
    [
        ("valid", "", "", 0, True),
        ("stale", "valid", "valid", 0, False),
        ("link", "valid", "valid", 0, False),
        ("directory", "valid", "valid", 0, False),
        (None, "valid", "", 1, True),
        (None, "", "valid", 2, True),
        (None, "bad", "valid", 1, False),
        (None, "", "bad", 2, False),
        (None, "", "", 2, False),
    ],
)
def test_kind_install_checks_every_source(tmp_path, cached, browser, api, attempts, success):
    cache = tmp_path / "kind-linux-amd64"
    if cached == "link":
        target = tmp_path / "target"
        target.write_text("valid")
        cache.symlink_to(target)
    elif cached == "directory":
        cache.mkdir()
    elif cached:
        cache.write_text(cached)
    # Substitute only the digest for this tiny fixture. An empty response simulates HTTP 403.
    digest = hashlib.sha256(b"valid").hexdigest()
    script, changes = re.subn(r"(?m)^kind_sha256=[0-9a-f]{64}$", f"kind_sha256={digest}", SCRIPT.read_text())
    assert changes == 1
    commands = """
if [[ "$OSTYPE" == darwin* ]]; then sha256sum() { shasum -a 256 "$@"; }; fi
curl() {
    echo "$*" >> downloads
    while [[ "$1" != --output ]]; do shift; done
    case "$3" in
        https://github.com/kubernetes-sigs/kind/releases/download/*/kind-linux-amd64) data="$BROWSER" ;;
        https://api.github.com/repos/kubernetes-sigs/kind/releases/assets/*) data="$API" ;;
        *) return 1 ;;
    esac
    printf '%s' "${data:-partial}" > "$2"
    [[ -n "$data" ]] || return 22
}
"""
    binary = tmp_path / "bin/kind"
    result = subprocess.run(
        ["bash", "-c", commands + script, "install-kind", str(binary)],
        env={"PATH": os.environ["PATH"], "BROWSER": browser, "API": api, "KIND_CACHE_FILE": str(cache)},
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=10,
    )
    downloads = tmp_path / "downloads"
    assert (len(downloads.read_text().splitlines()) if downloads.exists() else 0) == attempts
    assert (result.returncode == 0) is success, result.stderr
    assert binary.exists() is success
    assert not list(binary.parent.glob("kind.*"))
    if success:
        assert os.access(binary, os.X_OK)
        assert binary.read_bytes() == cache.read_bytes() == b"valid"
        assert not os.access(cache, os.X_OK)
    elif not cached:
        assert not cache.exists()
