"""Run phase one's original write path with or without probes, in a temporary tree."""

import argparse
import shutil
import subprocess
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
BASE = "993cf5a4c791f78209b4a77a72af0ed92b02f236"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--test", action="store_true", help="run tests instead of timing writes")
    parser.add_argument("--baseline", action="store_true", help="disable internal probes")
    parser.add_argument("--batches", action="store_true", help="measure write_batch sizes 1, 4, 16")
    args = parser.parse_args()
    if args.batches and (args.test or not args.baseline):
        parser.error("--batches requires --baseline and cannot be combined with --test")

    with tempfile.TemporaryDirectory(prefix="mini-lsm-profile-") as tmp:
        workspace = Path(tmp)
        # A queued request can run on a different thread. The phase-one TLS
        # probes are valid only for the pre-queue engine.
        archive = subprocess.check_output(
            ["git", "archive", BASE, "Cargo.toml", "Cargo.lock", "rust-toolchain.toml",
             "mini-lsm", "mini-skiplist", "benchmark/Cargo.toml", "benchmark/src", "xtask"],
            cwd=ROOT,
        )
        subprocess.run(["tar", "-xf", "-"], input=archive, cwd=workspace, check=True)
        crate = workspace / "mini-lsm"
        with (crate / "Cargo.toml").open("a") as manifest:
            manifest.write('\n[[bench]]\nname = "concurrent_write"\nharness = false\n')
        bench = Path("mini-lsm/benches/concurrent_write.rs")
        source = (ROOT / bench).read_text()
        start = source.index('    let mode = if cfg!')
        end = source.index('    let workload =', start)
        (workspace / bench).write_text(source[:start] + '    let mode = "base";\n' + source[end:])
        shutil.copy2(ROOT / "mini-lsm/tests/concurrent_write.rs", crate / "tests")
        if not args.baseline:
            shutil.copy2(HERE / "write_profile.rs", crate / "src")
            subprocess.run(
                ["git", "apply", "--no-index", HERE / "profile.patch"],
                cwd=workspace, check=True,
            )
        command = ["cargo", "test" if args.test else "bench"]
        command.extend(["--locked", "-p", "mini-lsm", "--no-default-features"])
        command.extend(["--target-dir", ROOT / "target/write-profile"])
        if not args.test:
            command.extend(["--bench", "concurrent_write"])
            if args.batches:
                command.extend(["--", "--batches"])
        subprocess.run(command, cwd=workspace, check=True)


if __name__ == "__main__":
    main()
