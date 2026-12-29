"""Validate broker requirement indexes and their evidence against this checkout."""

import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SPEC = ROOT / "docs/spec"


def check_symbol(location: str) -> None:
    path, symbol = location.split("::")
    text = (ROOT / path).read_text(encoding="utf-8")
    if not re.search(rf"\bfn\s+{re.escape(symbol)}\s*\(", text):
        raise ValueError(f"Missing symbol {location}")


def check(version: str) -> None:
    base = f"mqtt-v{version}"
    document = (SPEC / f"{base}.md").read_text(encoding="utf-8")
    index = json.loads((SPEC / f"{base}.requirements.json").read_text(encoding="utf-8"))
    if index["role"] != "server" or index["spec_version"] != version:
        raise ValueError(f"{base} has incorrect metadata")
    ids = set()
    tested = 0
    for row in index["requirements"]:
        key = row["id"]
        if key in ids:
            raise ValueError(f"Duplicate {key}")
        ids.add(key)
        status = row["compliance_status"]
        if status == "tested":
            check_symbol(row["evidence"])
            check_symbol(row["test_coverage"])
            tested += 1
        elif status != "unreviewed":
            raise ValueError(f"Unknown review status for {key}")
    references = set(re.findall(r"MQTT-\d+(?:\.\d+)+-\d+", document))
    # OASIS uses a dot before the final number for this 3.1.1 requirement.
    if version == "3.1.1" and "[MQTT-3.1.2.7]" in document:
        references.add("MQTT-3.1.2.7")
    if references != ids:
        raise ValueError(f"{base} mismatched IDs {sorted(references ^ ids)}")
    print(f"{base} has {len(ids)} indexed requirements and {tested} with test evidence")


if __name__ == "__main__":
    check("3.1.1")
    check("5.0")
