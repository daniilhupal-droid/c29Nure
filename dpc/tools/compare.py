"""Compare two answers of the api by keys, not by row order (O4.3, O5.5). Standard library only.

    python3 dpc/tools/compare.py report      # GET /v1/reports/main  vs  /v1/reports/main/reference
    python3 dpc/tools/compare.py panel       # GET /v1/panel         vs  /v1/panel/batch

Integers (counts, sums in kopecks) must be equal exactly, ctr within --tolerance (relative).
Environment: API (default http://localhost:8000), API_TOKEN (default dev-token)."""

import argparse
import json
import os
import sys
import urllib.request

API = os.environ.get("API", "http://localhost:8000")
TOKEN = os.environ.get("API_TOKEN", "dev-token")
SETS = {
    "report": ("/v1/reports/main", "/v1/reports/main/reference", "rows", ("campaign_id", "site")),
    "panel": ("/v1/panel", "/v1/panel/batch", "windows", ("campaign_id", "window_start")),
}
IGNORE = {"batch_id", "written_at"}


def fetch(path: str) -> dict:
    request = urllib.request.Request(API + path, headers={"Authorization": f"Bearer {TOKEN}"})
    with urllib.request.urlopen(request, timeout=60) as reply:
        return json.loads(reply.read())


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("what", choices=SETS)
    parser.add_argument("--tolerance", type=float, default=1e-9)
    args = parser.parse_args()
    left_path, right_path, field, keys = SETS[args.what]
    left = {tuple(r[k] for k in keys): r for r in fetch(left_path)[field]}
    right = {tuple(r[k] for k in keys): r for r in fetch(right_path)[field]}

    problems = [f"only in {left_path}: {k}" for k in left.keys() - right.keys()]
    problems += [f"only in {right_path}: {k}" for k in right.keys() - left.keys()]
    for key in left.keys() & right.keys():
        for name, value in left[key].items():
            other = right[key].get(name)
            if name in IGNORE:
                continue
            if isinstance(value, float) or isinstance(other, float):
                if abs(value - other) > args.tolerance * max(1.0, abs(other)):
                    problems.append(f"{key} {name}: {value} != {other}")
            elif value != other:
                problems.append(f"{key} {name}: {value} != {other}")

    print(f"{args.what}: {len(left)} rows vs {len(right)} rows, differences: {len(problems)}")
    for line in problems[:20]:
        print("  " + line)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
