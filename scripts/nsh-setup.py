"""Run a downstream build with NSH Setup on its private PATH."""
import argparse
import hashlib
import io
import os
from pathlib import Path
import platform
import subprocess
import sys
import tarfile
import tempfile
import urllib.request
import zipfile

VERSION = "v0.1.2"
RELEASE = f"https://github.com/huacnlee/nsh-setup/releases/download/{VERSION}"
ASSETS = {
    ("win32", "x86_64"): ("nsh-setup-windows-x86_64.zip",
                          "d1a3927b307cf85121dd42e883489afc6df56aaabc709069f11e05694c745b4d"),
    ("linux", "x86_64"): ("nsh-setup-linux-x86_64.tar.gz",
                          "d5b4be6ce19689814a4498bc447a1a57cf019689ec759c18ab3e26f086a2b064"),
    ("darwin", "arm64"): ("nsh-setup-macos-aarch64.tar.gz",
                          "d9d7004efd6fb40ece5a5d71a3ecb80f33b8ebdf9a397b883a2d08beb5df4d32"),
}


def unpack(directory, archive):
    cpu = platform.machine().lower()
    host = (sys.platform, "x86_64" if cpu == "amd64" else cpu)
    if host not in ASSETS:
        raise SystemExit(f"NSH Setup {VERSION} has no compiler for {host}")
    name, digest = ASSETS[host]
    if archive:
        data = archive.read_bytes()
    else:
        with urllib.request.urlopen(f"{RELEASE}/{name}", timeout=90) as response:
            data = response.read()
    if hashlib.sha256(data).hexdigest() != digest:
        raise SystemExit(f"NSH Setup {VERSION}: SHA256 mismatch for {name}")
    if name.endswith(".zip"):
        with zipfile.ZipFile(io.BytesIO(data)) as package:
            package.extractall(directory)
    else:
        with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as package:
            package.extractall(directory, filter="data")
    return directory / "nsh-setup"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, help=f"local NSH Setup {VERSION} archive for offline builds")
    parser.add_argument("command", help="iscc or a downstream build command")
    parser.add_argument("arguments", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as temp:
        tools = unpack(Path(temp), args.archive)
        compiler = tools / ("ISCC.exe" if sys.platform == "win32" else "iscc")
        if not compiler.is_file():
            raise SystemExit(f"missing NSH Setup compiler: {compiler}")
        env = dict(os.environ, PATH=str(tools) + os.pathsep + os.environ["PATH"])
        # Windows resolves the initial command before applying the child's PATH.
        if args.command.lower() in ("iscc", "iscc.exe"):
            args.command = str(compiler)
        return subprocess.run([args.command, *args.arguments], env=env).returncode


if __name__ == "__main__":
    sys.exit(main())
