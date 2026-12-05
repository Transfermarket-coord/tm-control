#!/usr/bin/env python3
"""Create a byte-bound Transfermarkt worker manifest from the daily scrape ledger.

The loader must verify this manifest before it advances a partition checkpoint.  A successful
container exit is deliberately insufficient: EMPTY and FAILED records are retained and make the
worker run unsuccessful.
"""
from __future__ import annotations

import argparse
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--ledger", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--account", required=True)
    parser.add_argument("--season", required=True, type=int)
    args = parser.parse_args()
    rows = []
    failed = False
    for line in args.ledger.read_text(encoding="utf-8").splitlines():
        competition, status, digest, count = line.split("\t")
        if status not in {"READY", "EMPTY", "FAILED"}:
            raise ValueError(f"unknown manifest status: {status}")
        if status == "READY":
            if len(digest) != 64 or any(c not in "0123456789abcdef" for c in digest):
                raise ValueError(f"invalid digest for {competition}")
            if int(count) <= 0:
                raise ValueError(f"READY partition has no records: {competition}")
        else:
            failed = True
            if digest or count != "0":
                raise ValueError(f"non-ready partition has payload data: {competition}")
        rows.append({"competition": competition, "status": status, "sha256": digest or None, "rows": int(count)})
    if not rows:
        raise ValueError("manifest ledger is empty")
    payload = {
        "schema_version": 1,
        "account_id": str(args.account),
        "season": args.season,
        "observed_at": datetime.now(timezone.utc).isoformat(),
        "partitions": sorted(rows, key=lambda value: value["competition"]),
    }
    payload["manifest_sha256"] = hashlib.sha256(
        json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(payload, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    return 2 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
