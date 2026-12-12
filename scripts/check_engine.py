"""Exercise a disposable server, including actual SIGKILL and on-disk recovery."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request


ROOT = Path(__file__).resolve().parents[1]


def start(env, *args):
    started = time.monotonic()
    process = subprocess.Popen([str(ROOT / "bin/server"), *args], env=env, stderr=subprocess.PIPE, text=True)
    try:
        for line in process.stderr:
            record = json.loads(line)
            if record.get("msg") == "listening":
                base = "http://" + record["address"]
                with urllib.request.urlopen(base + "/healthz", timeout=3) as response:
                    assert response.status == 200
                print(f"Ready in {1000 * (time.monotonic() - started):.1f} ms", flush=True)
                threading.Thread(target=drain, args=(process.stderr,), daemon=True).start()
                return process, base
            if record.get("level") == "ERROR":
                raise RuntimeError(record)
        raise RuntimeError("server exited before listening")
    except BaseException:
        process.kill()
        process.wait()
        raise


def drain(lines):
    for line in lines:
        record = json.loads(line)
        if record.get("level") in {"WARN", "ERROR"}:
            print(record["level"], record["msg"], record.get("kind", ""), record.get("error", ""), flush=True)


def check(args, folder):
    env = dict(PATH=os.environ["PATH"], HOST="127.0.0.1", PORT="0",
               DB_PATH=str(folder / "engine.sqlite"), NO_PROXY="*")
    test = [sys.executable, "-B", str(ROOT / "evals/run_stress.py")]
    state = str(folder / "state.json")
    process, url = start(env)
    try:
        subprocess.run(test + ["--url", url, "--profile", args.profile, "--max-p99-ms", "1000"], env=env, check=True)
        subprocess.run(test + ["--url", url, "--save-state", state], env=env, check=True)
        process.kill()
        process.wait(timeout=10)
        process, url = start(env)
        subprocess.run(test + ["--url", url, "--after-restart", state], env=env, check=True)
    finally:
        process.terminate()
        process.wait(timeout=12)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", choices=["quick", "stress"], default="quick")
    with tempfile.TemporaryDirectory() as directory:
        check(parser.parse_args(), Path(directory))
