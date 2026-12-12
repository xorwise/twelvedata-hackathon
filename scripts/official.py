"""Materialize just the pinned, verified organizer checks for an optional public run."""

import hashlib
from pathlib import Path
import sys
import urllib.request


REVISION = "2e3823144cdefe625be24935c35fd06313dd95b6"
BASE = f"https://raw.githubusercontent.com/twelvedata/hackathon-backend/{REVISION}/evals"
FILES = {
    "run_evals.py": "7fc49f4722d4c6e255059618e5b6e9db84411021f1aaebcaf47534b7d3594939",
    "public_cases.json": "e9c9ca34ec712ddf292ace95c72afaaa46183b2bb199a4db128dca09d30e4bed",
    "public_candles.json": "bc87343036db8b55d598134380cd85bc5b60240eb035793d14c863bbc35457ca",
}


def prepare(folder):
    default = Path(__file__).resolve().parents[1] / ".cache/official/evals"
    if folder.resolve() != default:
        missing = [name for name in FILES if not (folder / name).is_file()]
        if missing:
            raise SystemExit(f"Missing in {folder}: {', '.join(missing)}")
        print(f"Using supplied organizer tests in {folder}")
        return
    folder.mkdir(parents=True, exist_ok=True)
    for name, expected in FILES.items():
        path = folder / name
        cached = path.is_file()
        if cached:
            data = path.read_bytes()
        else:
            try:
                with urllib.request.urlopen(f"{BASE}/{name}", timeout=20) as response:
                    data = response.read(1 << 20)
            except OSError as err:
                raise SystemExit(f"Cannot fetch {name}: {err}. Use PUBLIC=/path/to/hackathon-backend/evals.") from err
        if hashlib.sha256(data).hexdigest() != expected:
            raise SystemExit(f"Unexpected digest for {name}. Check the revision or supply PUBLIC=/path/to/trusted/evals.")
        if not cached:
            with path.open("xb") as output:
                output.write(data)
    print(f"Verified Twelve Data public checks at {REVISION[:12]}")


if __name__ == "__main__":
    prepare(Path(sys.argv[1]))
