"""The valid-events value, parsed. Pure Python, so unit tests run without PyFlink.

The field list is the Value table in docs/contracts/valid-events.md. The validator
already guarantees types and ranges, so this only checks the field set: a missing or
extra field means the contract and the producer have drifted, and we want to see it.
"""
import json
from dataclasses import dataclass, fields
from typing import List, Optional


@dataclass(frozen=True)
class ValidEvent:
    """One valid-events value. Fields and order follow the contract's Value table.

    The first nine come from the device line (schema.json), the rest are added by
    ingestion. Frozen, so an event cannot be changed after it is parsed.
    """
    device_id: str
    ts: str
    seq: int
    heart_rate_bpm: float
    spo2_pct: float
    steps_cumulative: int
    skin_temp_c: float
    battery_pct: float
    activity: str
    source_id: str
    run_id: str
    connection_id: str
    line_no: int
    ingested_at: str
    origin: str
    replay_of: Optional[str]
    validated_at: str
    contract_version: str
    aliases_applied: Optional[List[str]]


# The contract's field names, taken from the dataclass so the two cannot disagree.
FIELDS = [f.name for f in fields(ValidEvent)]


def parse(line):
    """Parse one valid-events value (str or bytes) into a ValidEvent.

    Raises ValueError if the line is not JSON, is not a JSON object, or has a
    field set that differs from the contract (a missing or an extra field).
    Types and ranges are not checked: the validator already did that.
    """
    obj = json.loads(line)
    if not isinstance(obj, dict):
        raise ValueError(f"expected a JSON object, got {type(obj).__name__}")
    missing = [name for name in FIELDS if name not in obj]
    extra = sorted(set(obj) - set(FIELDS))
    if missing or extra:
        raise ValueError(f"field set differs from the contract: missing={missing} extra={extra}")
    return ValidEvent(**obj)
