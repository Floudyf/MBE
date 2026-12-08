"""Inventory the tracked research surface without opening datasets or run archives."""

import argparse
import ast
import hashlib
import json
import re
from pathlib import Path


def read(root, name):
    return (root / name).read_text(encoding="utf-8-sig")


def files(root, name, pattern):
    return sorted(path for path in (root / name).rglob(pattern) if path.is_file())


def api_routes(root):
    result = {}
    for path in files(root, "backend/app/api", "*.py"):
        routes = []
        for node in ast.walk(ast.parse(read(root, path.relative_to(root)))):
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            for item in node.decorator_list:
                if isinstance(item, ast.Call) and isinstance(item.func, ast.Attribute) and item.args:
                    method, route = item.func.attr, item.args[0]
                    if method in {"get", "post", "put", "patch", "delete"} and isinstance(route, ast.Constant):
                        routes.append(f"{method.upper()} {route.value}")
        if routes:
            result[path.name] = sorted(routes)
    return result


def manifest_hashes(root, name, pattern):
    return {
        path.relative_to(root).as_posix(): hashlib.sha256(read(root, path.relative_to(root)).encode()).hexdigest()
        for path in files(root, name, pattern)
    }


def snapshot(root, revision):
    catalog = read(root, "frontend/src/v5FormalExperimentCatalog.ts")
    validator = read(root, "backend/app/services/v5_formal_plan_validator.py")
    return {
        "revision": revision,
        "method_ids": sorted(set(re.findall(r'methodId:\s*"([^"]+)"', catalog) + re.findall(r'method_id\s*=\s*["\']([^"\']+)', validator))),
        "suite_ids": sorted(set(re.findall(r'\{ id:\s*"([^"]+)"', catalog))),
        "api_routes": api_routes(root),
        "dataset_manifests": manifest_hashes(root, "data/workloads/manifests", "*.*"),
        "plugin_manifests": manifest_hashes(root, "configs/plugins", "*.*"),
        "runtime_registry": manifest_hashes(root, "executor/v5", "registry.go"),
        "tracked_backend_tests": [path.relative_to(root).as_posix() for path in files(root, "backend/tests", "test_*.py")],
        "tracked_browser_tests": [path.relative_to(root).as_posix() for path in files(root, "frontend/tests", "*.spec.ts")],
    }


def compare(original, current):
    differences = []
    for field, previous in original.items():
        now = current.get(field)
        if field == "revision":
            continue
        if isinstance(previous, list):
            differences += [f"{field}: missing {value}" for value in sorted(set(previous) - set(now or []))]
            continue
        for key, value in previous.items():
            if isinstance(value, list):
                missing = sorted(set(value) - set((now or {}).get(key, [])))
                differences += [f"{field}: {key} missing {item}" for item in missing]
            elif value != (now or {}).get(key):
                differences.append(f"{field}: changed or missing {key}")
    return differences


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--revision", default="workspace")
    parser.add_argument("--out", type=Path)
    parser.add_argument("--compare", type=Path)
    args = parser.parse_args()
    data = snapshot(args.root, args.revision)
    if args.out:
        args.out.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    if args.compare:
        problems = compare(json.loads(args.compare.read_text(encoding="utf-8")), data)
        for problem in problems:
            print(problem)
        if problems:
            return 1
        print("Legacy capability inventory preserved.")
    if not args.out and not args.compare:
        print(json.dumps(data, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
