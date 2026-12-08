"""Use the same V6 experiment and RunGroup APIs as the research workbench."""

from __future__ import annotations

import argparse
import json
import shutil
import sys
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen


V5_GROUPS = "/api/v5/formal/run-groups"
V6_GROUPS = "/api/v6/experiments/run-groups"


def request(url: str, *, data: dict | None = None, query: dict | None = None):
    if query:
        url += "?" + urlencode(query)
    body = json.dumps(data).encode("utf-8") if data is not None else None
    return urlopen(Request(url, data=body, headers={"Content-Type": "application/json"}), timeout=60)


def read_json(url: str, *, data: dict | None = None, query: dict | None = None) -> dict:
    with request(url, data=data, query=query) as response:
        return json.load(response)


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser(description=__doc__)
    result.add_argument("--url", default="http://127.0.0.1:8000", help="MBE API origin")
    commands = result.add_subparsers(dest="command", required=True)
    commands.add_parser("capabilities", help="Inspect the platform capability registry")
    commands.add_parser("preview", help="Validate and preview an experiment plan").add_argument("plan", type=Path)
    launch = commands.add_parser("launch", help="Queue a previously previewed experiment")
    launch.add_argument("plan", type=Path)
    launch.add_argument("--preview-digest", required=True)
    commands.add_parser("status", help="Fetch group and Child status").add_argument("group")
    evidence = commands.add_parser("events", help="Read a page of management or business network evidence")
    evidence.add_argument("group")
    evidence.add_argument("child")
    evidence.add_argument("--attempt", type=int)
    evidence.add_argument("--cursor", type=int, default=0)
    evidence.add_argument("--node", help="Select a business node's network event stream, e.g. n0")
    snapshot = commands.add_parser("snapshot", help="Inspect actual node and resource observations for an attempt")
    snapshot.add_argument("group")
    snapshot.add_argument("child")
    snapshot.add_argument("--attempt", type=int)
    commands.add_parser("configuration", help="Print the archived experiment request for another preflight").add_argument("group")
    export = commands.add_parser("export", help="Download the existing reproducibility bundle")
    export.add_argument("group")
    export.add_argument("destination", type=Path)
    return result


def execute(args: argparse.Namespace) -> dict:
    base = args.url.rstrip("/")
    if args.command == "capabilities":
        return read_json(base + "/api/v6/capabilities")
    if args.command in {"preview", "launch"}:
        data = json.loads(args.plan.read_text(encoding="utf-8-sig"))
        if not isinstance(data, dict):
            raise ValueError("experiment plan must be a JSON object")
        if args.command == "preview":
            return read_json(base + "/api/v6/experiments/preview", data=data)
        return read_json(base + V6_GROUPS, data={**data, "preview_digest": args.preview_digest})
    group = quote(args.group, safe="")
    if args.command == "status":
        return read_json(base + f"{V5_GROUPS}/{group}")
    if args.command == "configuration":
        return read_json(base + f"{V6_GROUPS}/{group}/configuration")
    if args.command == "snapshot":
        child = quote(args.child, safe="")
        query = {"attempt": args.attempt} if args.attempt is not None else None
        return read_json(base + f"{V6_GROUPS}/{group}/children/{child}/snapshot", query=query)
    if args.command == "events":
        child = quote(args.child, safe="")
        query = {"cursor": args.cursor}
        if args.attempt is not None:
            query["attempt"] = args.attempt
        if args.node:
            query["node"] = args.node
        return read_json(base + f"{V6_GROUPS}/{group}/children/{child}/events", query=query)
    with request(base + f"{V5_GROUPS}/{group}/bundle") as response, args.destination.open("xb") as output:
        shutil.copyfileobj(response, output)
    return {"destination": str(args.destination), "run_group_id": args.group}


def main() -> int:
    try:
        result = execute(parser().parse_args())
    except HTTPError as exc:
        print(f"HTTP {exc.code}: {exc.read().decode('utf-8', errors='replace')}", file=sys.stderr)
        return 1
    except (OSError, ValueError, URLError) as exc:
        print(str(exc), file=sys.stderr)
        return 1
    print(json.dumps(result, ensure_ascii=True, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
