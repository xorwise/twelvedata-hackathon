"""Run the real service with a disposable database and a loopback-only exchange."""

import argparse
import os
from pathlib import Path
import subprocess
import tempfile

from check_engine import ROOT, start


def demo(args, folder):
    source = args.public / "public_candles.json"
    if not source.is_file():
        raise SystemExit(f"Missing {source}. Set PUBLIC to the organizer's evals directory.")
    env = dict(PATH=os.environ["PATH"], NO_PROXY="*", HOST="127.0.0.1", PORT=str(args.port), DB_PATH=str(folder / "demo.sqlite"))
    with subprocess.Popen([str(ROOT / "bin/marketlab"), str(source)], stdout=subprocess.PIPE, text=True, env=env) as market:
        try:
            address = market.stdout.readline().strip()
            if not address.startswith("http://127.0.0.1:"):
                raise RuntimeError("could not start fixture exchange")
            env.update(TD_REST_URL=address, TD_WS_URL=address.replace("http://", "ws://") + "/feed")
            server, base = start(env)
            try:
                print(f"Latch demo: {base}/  |  Synthetic stream: 99.75 / 100.25  |  Try Price > 100", flush=True)
                if args.check_ui:
                    subprocess.run(["node", str(ROOT / "scripts/check_ui.cjs"), base], check=True, timeout=90)
                elif server.wait():
                    raise SystemExit("engine stopped unexpectedly")
            finally:
                server.terminate()
                server.wait(timeout=15)
        finally:
            market.terminate()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--public", type=Path, default=ROOT / ".cache/official/evals")
    parser.add_argument("--check-ui", action="store_true")
    with tempfile.TemporaryDirectory() as directory:
        try:
            demo(parser.parse_args(), Path(directory))
        except KeyboardInterrupt:
            pass
