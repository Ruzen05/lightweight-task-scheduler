"""Sample failing Python job for demonstrating retries, alerts, and error logs."""

from __future__ import annotations

import argparse
import sys
import time


def main() -> int:
    parser = argparse.ArgumentParser(description="Sample job that fails or times out on demand.")
    parser.add_argument("--exit-code", type=int, default=1, help="Non-zero exit code to return")
    parser.add_argument("--sleep", type=float, default=0.0, help="Seconds to sleep before exiting")
    args = parser.parse_args()

    print("Starting sample failing_job...", flush=True)
    if args.sleep > 0:
        time.sleep(args.sleep)

    print(
        f"ERROR: Upstream warehouse connection refused (simulated exit={args.exit_code}).",
        file=sys.stderr,
        flush=True,
    )
    return args.exit_code


if __name__ == "__main__":
    raise SystemExit(main())
