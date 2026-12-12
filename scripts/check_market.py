"""Run the unmodified public suite against the actual binary, never a public deployment."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import urllib.request

from check_engine import ROOT, start


def status(base):
    with urllib.request.urlopen(base + "/status", timeout=4) as response:
        print(json.dumps(json.load(response)), flush=True)


def run(args, folder, upstream=None):
    env = dict(PATH=os.environ["PATH"], HOST="127.0.0.1", PORT="0",
               DB_PATH=str(folder / "engine.sqlite"), NO_PROXY="*")
    if upstream:
        env.update(TD_REST_URL=upstream, TD_WS_URL=upstream.replace("http://", "ws://") + "/feed")
    else:
        for key in ["TWELVE_DATA_API_KEY_FILE", "TWELVE_DATA_API_KEY"]:
            if os.environ.get(key):
                env[key] = os.environ[key]
                break
        else:
            raise RuntimeError("--live requires TWELVE_DATA_API_KEY or TWELVE_DATA_API_KEY_FILE")
    cases = args.public / "public_cases.json"
    runner_env = dict(PATH=env["PATH"], NO_PROXY="*")
    if args.extended:
        cases = folder / "extended.json"
        with cases.open("w") as output:
            subprocess.run([sys.executable, "-B", str(ROOT / "evals/extend_cases.py"), str(args.public)],
                           stdout=output, env=runner_env, check=True)
    test = [sys.executable, "-u", "-B", str(args.public / "run_evals.py"), "--cases", str(cases)]
    state = str(folder / "state.json")
    process, url = start(env)
    try:
        result = subprocess.run(test + ["--url", url, "--save-state", state], env=runner_env)
        status(url)
        if Path(state).is_file():
            process.kill()
            process.wait(timeout=10)
            process, url = start(env)
            restart = subprocess.run(test + ["--url", url, "--after-restart", state], env=runner_env)
            status(url)
            restart.check_returncode()
        result.check_returncode()
    finally:
        process.terminate()
        process.wait(timeout=15)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--public", type=Path, default=ROOT / ".cache/official/evals")
    parser.add_argument("--live", action="store_true", help="use one real WebSocket and spend REST credits")
    parser.add_argument("--extended", action="store_true")
    options = parser.parse_args()
    with tempfile.TemporaryDirectory() as directory:
        if options.live:
            run(options, Path(directory))
        else:
            with subprocess.Popen([str(ROOT / "bin/marketlab"), str(options.public / "public_candles.json")],
                                  stdout=subprocess.PIPE, text=True) as server:
                try:
                    address = server.stdout.readline().strip()
                    if not address.startswith("http://127.0.0.1:"):
                        raise RuntimeError("fixture service failed to start")
                    run(options, Path(directory), address)
                finally:
                    server.terminate()
