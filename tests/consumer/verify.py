"""Run the downstream application outside both workspaces, without a registry update."""

import argparse
import io
import os
from pathlib import Path
import shutil
import subprocess

import tempfile
import zipfile


FIXTURE = Path(__file__).resolve().parent
ROOT = FIXTURE.parents[1]


def verify(directory, toolchain, source):
    sdk = directory / "operis"
    app = directory / "report-desk"
    target = directory / "target"
    if directory.is_relative_to(ROOT.parent):
        raise SystemExit("Choose a system temp directory outside the source tree")
    for parent in directory.parents:
        for name in (".cargo/config", ".cargo/config.toml", "rust-toolchain", "rust-toolchain.toml", "Cargo.toml"):
            if (parent / name).is_file():
                raise SystemExit(f"Not isolated: {parent / name}")
    env = os.environ.copy()
    for key in list(env):
        if key not in ("CARGO_HOME", "RUSTUP_HOME") and key.startswith(("CARGO_", "RUST")):
            del env[key]
    cargo_home = Path(env.get("CARGO_HOME", Path.home() / ".cargo"))
    if any((cargo_home / file).exists() for file in ("config", "config.toml")):
        raise SystemExit("Use a Cargo home without global configuration overrides")
    env.update(CARGO_TARGET_DIR=str(target), CARGO_NET_OFFLINE="true")
    if source is not None:
        # Reuse the same app with an unpacked local package, not a registry install.
        source = source.resolve(strict=True)
        shutil.copytree(source, sdk, ignore=shutil.ignore_patterns("target", ".git"))
        print("SDK directory:", source, flush=True)
    else:
        revision = subprocess.check_output(["git", "--no-pager", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
        archive = subprocess.check_output(["git", "--no-pager", "archive", "--format=zip", revision], cwd=ROOT)
        with zipfile.ZipFile(io.BytesIO(archive)) as files:
            files.extractall(sdk)
        print("SDK commit:", revision, flush=True)
    shutil.copytree(FIXTURE, app, ignore=shutil.ignore_patterns("target", "Cargo.lock", "__pycache__"))
    manifest = app / "Cargo.toml"
    text = manifest.read_text(encoding="utf-8")
    if text.count('path = "../.."') != 1:
        raise SystemExit("Expected exactly one SDK path in the consumer manifest")
    manifest.write_text(text.replace('path = "../.."', 'path = "../operis"'), encoding="utf-8")

    def run(*args, capture=False):
        return subprocess.run(["rustup", "run", toolchain, *args], cwd=app, env=env,
                              check=True, text=True, stdout=subprocess.PIPE if capture else None).stdout

    print("Consumer:", app, flush=True)
    run("rustc", "-vV")
    run("cargo", "--version")
    run("cargo", "generate-lockfile", "--offline")
    flags = ["--locked", "--offline"]
    run("cargo", "run", *flags)
    for features in ("", "schedule", "sqlite", "sqlite,schedule"):
        selected = ["--features", features] if features else []
        tree = run("cargo", "tree", *flags, *selected, "--edges", "normal,build", "--prefix", "none", capture=True)
        packages = {line.split()[0] for line in tree.splitlines() if line}
        if not any(line.startswith("operis v") and f"({sdk})" in line for line in tree.splitlines()):
            raise SystemExit("Cargo did not select the isolated SDK")
        for feature, names in {"schedule": ("chrono", "chrono-tz"),
                               "sqlite": ("tokio-rusqlite", "libsqlite3-sys", "futures-lite", "tempfile")}.items():
            for name in names:
                if (name in packages) != (feature in features):
                    raise SystemExit(f"Unexpected dependency selection: {name} in {features!r}")
        print(features or "default", len(packages), "distinct names (including the app)", flush=True)
        run("cargo", "test", *flags, *selected, "--test", "workflows")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", nargs="?", type=Path, help="unpacked SDK directory (default: Git HEAD)")
    parser.add_argument("--toolchain", default="stable", help="installed rustup toolchain (default: stable)")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="operis-consumer-") as tmp:
        verify(Path(tmp).resolve(), args.toolchain, args.source)
