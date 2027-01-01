#!/usr/bin/env python3
"""Packs both programs of byok for one target, or checks the archives of all targets.

    package.py build --target TARGET --out DIRECTORY
    package.py assemble --out DIRECTORY
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import zipfile

ROOT = Path(__file__).resolve().parents[1]
WINDOWS = "x86_64-pc-windows-msvc"
TARGETS = ("aarch64-apple-darwin", "x86_64-apple-darwin",
           WINDOWS, "x86_64-unknown-linux-gnu")
# The device starts the worker that lies beside it, so they come in one archive.
PROGRAMS = ("byok", "byok-worker")
PROJECT = ("LICENSE", "NOTICE", "LICENSES/pi-MIT.txt")
NOTICES = "THIRD-PARTY-NOTICES.txt"


def require(condition, message):
    if not condition:
        raise SystemExit(f"packaging failed: {message}")


def run(*command):
    return subprocess.check_output(command, cwd=ROOT)


def clean_commit():
    require(not run("git", "status", "--porcelain"), "commit or remove the local changes first")
    return run("git", "rev-parse", "HEAD").decode().strip()


def metadata(*options):
    return json.loads(run("cargo", "metadata", "--locked", "--format-version=1", *options))["packages"]


def version():
    return next(p["version"] for p in metadata("--no-deps") if p["name"] == "byok-cli")


def file_name(program, target):
    return program + (".exe" if "windows" in target else "")


def archive_name(target):
    return f"byok-{version()}-{target}.zip"


def is_for(data, target):
    """Reads the header of the program, because a wrong name of a file proves nothing."""
    if target.endswith("apple-darwin"):
        cpu = 0x0100000C if target.startswith("aarch64") else 0x01000007
        return data[:4] == b"\xcf\xfa\xed\xfe" and int.from_bytes(data[4:8], "little") == cpu
    if "windows" in target:
        header = int.from_bytes(data[60:64], "little")
        return data[:2] == b"MZ" and data[header:header + 6] == b"PE\0\0\x64\x86"
    return data[:6] == b"\x7fELF\x02\x01" and data[18:20] == b"\x3e\0"


def check_programs(directory, target):
    """Starts both, and compares what they say about their version."""
    device, worker = (directory / file_name(program, target) for program in PROGRAMS)
    said = subprocess.run([device, "--version"], capture_output=True, timeout=60, check=True)
    require(said.stdout.decode().strip() == f"byok {version()}", f"byok says {said.stdout!r}")
    # It greets first, and ends when nobody answers.
    said = subprocess.run([worker], stdin=subprocess.DEVNULL, capture_output=True, timeout=60, check=True)
    require(json.dumps(version()).encode() in said.stdout, f"the worker says {said.stdout!r}")


def licenses(package):
    directory = Path(package["manifest_path"]).parent
    names = ("license", "licence", "copying", "notice", "copyright", "unlicense")
    files = [f for f in sorted(directory.iterdir()) if f.is_file() and f.name.lower().startswith(names)]
    return [(f.name, f.read_text(encoding="utf-8", errors="replace")) for f in files]


def third_party(packages):
    text = ["What the programs of byok contain or were built with, and under which licenses.\n"]
    missing = []
    for package in sorted(packages, key=lambda p: (p["name"], p["version"])):
        label = f'{package["name"]} {package["version"]}'
        found = licenses(package)
        if not found:
            missing.append(f'{label} ({package["license"]}, {package["repository"]})')
        text.append(f'\n=== {label} ({package["license"]}) ===\n')
        text.extend(f"--- {name}\n{body.strip()}\n" for name, body in found)
    require(not missing, "no license file in " + ", ".join(missing))
    return "\n".join(text).encode()


def installer_name():
    return Path(archive_name(WINDOWS)).stem + "-setup.exe"


def build_installer(payload, out, check_installer):
    compiler = Path(os.environ["NSH_SETUP_DIR"]).resolve()
    notices = payload / "LICENSES" / "nsh-setup"
    notices.mkdir()
    for name in ("LICENSE", "THIRD_PARTY_NOTICES.md", "LICENSES-CRATES.txt"):
        shutil.copyfile(compiler / name, notices / name)
    shutil.copyfile(ROOT / "scripts/byok.iss", payload.parent / "byok.iss")
    setup = payload.parent / installer_name()
    subprocess.run([compiler / "ISCC.exe", f"/DAppVersion={version()}", "/O.",
                    f"/F{setup.stem}", "byok.iss"], cwd=payload.parent, check=True)
    if check_installer:
        test_installer(setup, payload)
    shutil.copyfile(setup, out / setup.name)


def test_installer(setup, payload):
    installed = payload.parent / "installed"
    flags = ["/VERYSILENT", "/SUPPRESSMSGBOXES", "/NORESTART"]
    subprocess.run([setup, *flags, f"/DIR={installed}"], check=True, timeout=180)
    try:
        for path in payload.rglob("*"):
            if path.is_file():
                dest = installed / path.relative_to(payload)
                require(dest.read_bytes() == path.read_bytes(), f"installer changed {dest.name}")
        check_programs(installed, WINDOWS)
    finally:
        subprocess.run([installed / "unins000.exe", *flags], check=True, timeout=120)
    require(all(not (installed / file_name(p, WINDOWS)).exists() for p in PROGRAMS),
            "uninstaller left programs behind")


def build(out, target, check_installer):
    commit = clean_commit()
    packages = {p["id"]: p for p in metadata("--filter-platform", target)}
    lines = run("cargo", "build", "--release", "--locked", "--target", target, "--package", "byok-cli",
                "--package", "byok-worker", "--message-format=json-render-diagnostics").splitlines()
    artifacts = [a for a in map(json.loads, lines) if a["reason"] == "compiler-artifact"]
    # What cargo compiled for this target. The lock file has the packages of every system.
    used = [packages[i] for i in {a["package_id"] for a in artifacts} if packages[i]["source"]]
    programs = {a["target"]["name"]: Path(a["executable"]) for a in artifacts
                if a["executable"] and not packages[a["package_id"]]["source"]}
    require(sorted(programs) == sorted(PROGRAMS), f"cargo built {sorted(programs)}")
    files = {name: (ROOT / name).read_bytes() for name in PROJECT}
    files[NOTICES] = third_party(used)
    for name, path in programs.items():
        files[file_name(name, target)] = path.read_bytes()
        require(is_for(files[file_name(name, target)], target), f"{name} is not for {target}")
    out.mkdir(parents=True, exist_ok=True)
    path = out / archive_name(target)
    executable = {file_name(program, target) for program in PROGRAMS}
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as archive:
        for name, body in sorted(files.items()):
            entry = zipfile.ZipInfo(name)
            entry.create_system = 3
            entry.external_attr = (0o100755 if name in executable else 0o100644) << 16
            archive.writestr(entry, body, zipfile.ZIP_DEFLATED, 9)
    # What the archive holds, and not what cargo left in its own directory.
    with tempfile.TemporaryDirectory() as unpacked:
        with zipfile.ZipFile(path) as archive:
            payload = Path(unpacked) / "payload"
            archive.extractall(payload)
        for name in executable:
            (payload / name).chmod(0o755)
        check_programs(payload, target)
        if target == WINDOWS:
            build_installer(payload, out, check_installer)
    require(clean_commit() == commit, "the source changed")
    print(f"{path.name}: {commit}, {len(used)} packages, {path.stat().st_size} bytes")


def assemble(out):
    expected = {archive_name(target): target for target in TARGETS}
    installer = installer_name()
    found = {path.name for path in out.iterdir() if path.name != "SHA256SUMS"}
    require(found == set(expected) | {installer}, f"found {sorted(found)}")
    require(is_for((out / installer).read_bytes(), WINDOWS), "invalid Windows installer")
    for name, target in sorted(expected.items()):
        with zipfile.ZipFile(out / name) as archive:
            names = {*PROJECT, NOTICES, *(file_name(program, target) for program in PROGRAMS)}
            require(archive.testzip() is None and set(archive.namelist()) == names, f"{name} is broken")
            for program in PROGRAMS:
                require(is_for(archive.read(file_name(program, target)), target), f"{name} is mislabeled")
    sums = "".join(f"{hashlib.sha256((out / name).read_bytes()).hexdigest()}  {name}\n"
                   for name in sorted(found))
    (out / "SHA256SUMS").write_bytes(sums.encode())
    print(sums, end="")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    parser.add_argument("command", choices=("build", "assemble"))
    parser.add_argument("--target", choices=TARGETS)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--check-installer", action="store_true",
                        help="install and uninstall byok on a clean Windows runner")
    options = parser.parse_args()
    if options.check_installer and options.target != WINDOWS:
        parser.error("--check-installer requires the Windows target")
    if bool(options.target) != (options.command == "build"):
        parser.error("build needs --target, and assemble takes none")
    if options.command == "build":
        build(options.out.resolve(), options.target, options.check_installer)
    else:
        assemble(options.out.resolve())


if __name__ == "__main__":
    main()
