from __future__ import annotations

import hashlib
import json


def digest(value: object) -> str:
    document = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    return hashlib.sha256(document.encode("utf-8")).hexdigest()
