import hashlib
import json
import traceback
from pathlib import Path

from jsonschema import ValidationError, validate


CONTRACT_PATH = (
    Path(__file__).resolve().parent.parent
    / "contracts"
    / "order_event_v1.json"
)
with CONTRACT_PATH.open("r", encoding="utf-8") as contract_file:
    ORDER_SCHEMA = json.load(contract_file)


def compute_fingerprint(raw_payload: dict, error_category: str) -> str:
    keys_sig = (
        ",".join(sorted(raw_payload.keys()))
        if isinstance(raw_payload, dict)
        else "MALFORMED_JSON"
    )
    raw_sig = f"{error_category}|{keys_sig}"
    return hashlib.sha256(raw_sig.encode("utf-8")).hexdigest()[:16]


def process_and_validate_record(raw_json_str: str) -> dict:
    try:
        payload = json.loads(raw_json_str)
        if not isinstance(payload, dict):
            raise ValueError("Payload is not a JSON object")
    except (json.JSONDecodeError, ValueError) as exc:
        return {
            "is_valid": False,
            "dlq_payload": {
                "error_category": "CORRUPT_JSON",
                "error_message": str(exc),
                "fingerprint": compute_fingerprint({}, "CORRUPT_JSON"),
                "raw_data": raw_json_str,
                "traceback": traceback.format_exc(),
            },
        }

    if isinstance(payload.get("amount"), (int, float)) and payload["amount"] <= 0:
        category = "SEMANTIC_NEGATIVE_AMOUNT"
        return {
            "is_valid": False,
            "dlq_payload": {
                "error_category": category,
                "error_message": (
                    f"Amount must be > 0, got {payload.get('amount')}"
                ),
                "fingerprint": compute_fingerprint(payload, category),
                "raw_data": payload,
                "traceback": "",
            },
        }

    try:
        validate(instance=payload, schema=ORDER_SCHEMA)
    except ValidationError as exc:
        category = f"SCHEMA_DRIFT_{exc.validator.upper()}"
        return {
            "is_valid": False,
            "dlq_payload": {
                "error_category": category,
                "error_message": exc.message,
                "fingerprint": compute_fingerprint(payload, category),
                "raw_data": payload,
                "traceback": traceback.format_exc(),
            },
        }

    cleaned = {
        "event_id": str(payload["event_id"]),
        "order_id": int(payload["order_id"]),
        "user_id": int(payload["user_id"]),
        "amount": round(float(payload["amount"]), 2),
        "currency": str(payload["currency"]).upper(),
        "status": str(payload["status"]).upper(),
        "event_ts": str(payload["event_ts"]),
    }
    return {"is_valid": True, "record": cleaned}
