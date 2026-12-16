
"""Enforce project conventions on the dbt manifest. Run after `dbt parse`; exits 1 on any failure.

Rules:
  1. every model has an owner in meta
  2. every model has a description
  3. staging models start with stg_, intermediate models with int_
  4. every model has a primary key: a column tested both unique and not_null
  5. every source table has a freshness check
Materialization is deliberately not enforced: each model's is chosen from how its source grows.
"""
import json
import sys
from collections import defaultdict
from pathlib import Path

PROJECT = "paysim"
PREFIXES = {"staging": "stg_", "intermediate": "int_"}


def main(manifest_path: str) -> int:
    manifest = json.loads(Path(manifest_path).read_text())
    nodes = list(manifest["nodes"].values())
    models = {n["unique_id"]: n for n in nodes
              if n["resource_type"] == "model" and n["package_name"] == PROJECT}

    # model -> column -> which of unique / not_null it is tested with
    key_tests = defaultdict(lambda: defaultdict(set))
    for n in nodes:
        test = (n.get("test_metadata") or {}).get("name")
        if n["resource_type"] == "test" and test in ("unique", "not_null"):
            if n.get("attached_node") and n.get("column_name"):
                key_tests[n["attached_node"]][n["column_name"]].add(test)

    failures = []
    for uid, m in sorted(models.items(), key=lambda kv: kv[1]["name"]):
        name = m["name"]
        meta = {**(m.get("meta") or {}), **(m.get("config", {}).get("meta") or {})}
        if not meta.get("owner"):
            failures.append(f"{name}: no owner in meta")
        if not (m.get("description") or "").strip():
            failures.append(f"{name}: no description")
        layer = m["fqn"][1]  # e.g. ['paysim', 'staging', 'paysim', 'stg_x'] -> staging
        prefix = PREFIXES.get(layer)
        if prefix and not name.startswith(prefix):
            failures.append(f"{name}: {layer} models must start with {prefix}")
        if not any(tests >= {"unique", "not_null"} for tests in key_tests[uid].values()):
            failures.append(f"{name}: no primary key (a column tested both unique and not_null)")

    for s in manifest["sources"].values():
        if s["package_name"] != PROJECT:
            continue
        fresh = s.get("freshness") or s.get("config", {}).get("freshness") or {}
        if not any((fresh.get(k) or {}).get("count") for k in ("warn_after", "error_after")):
            failures.append(f"source {s['source_name']}.{s['name']}: no freshness check")

    print(f"Checked {len(models)} models against {PROJECT} conventions")
    for f in failures:
        print(f"  FAIL  {f}")
    print("All conventions pass" if not failures else f"{len(failures)} failure(s)")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1] if len(sys.argv) > 1 else "target/manifest.json"))
