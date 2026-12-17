import ast
import json
import os
import re
import tempfile
from pathlib import Path


ROOT_DIR = Path(__file__).resolve().parents[1]
TRANSFORMATIONS_PATH = ROOT_DIR / "engine" / "transformations.py"
CONTRACT_PATH = ROOT_DIR / "contracts" / "order_event_v1.json"
TARGET_FUNCTION = "process_and_validate_record"
PINNED_IMAGE_PATTERN = re.compile(
    r"^(?:[^@\s]+@sha256:[0-9a-f]{64}|sha256:[0-9a-f]{64})$"
)
MAX_TIMEOUT_SECONDS = 30

HARNESS = r'''
import json
import os
import sys
from pathlib import Path

from jsonschema import ValidationError, validate

SAFE_TYPES = {"bool", "dict", "float", "int", "list", "NoneType", "str"}
CONTRACT_FIELDS = (
    "event_id",
    "order_id",
    "user_id",
    "amount",
    "currency",
    "status",
    "event_ts",
)

def safe_type(value):
    name = type(value).__name__
    return name if name in SAFE_TYPES else "other"

def fail(reason, **details):
    print(json.dumps({"ok": False, "reason": reason, **details}, sort_keys=True))
    sys.exit(1)

def diagnose_record(expected, actual):
    if not isinstance(actual, dict):
        return {
            "assertion_name": "golden_record_shape",
            "field_path": "record",
            "expected_type": "dict",
            "actual_type": safe_type(actual),
        }
    missing = [key for key in expected if key not in actual]
    if missing:
        field = missing[0]
        return {
            "assertion_name": "golden_record_field",
            "field_path": "record." + field,
            "expected_type": safe_type(expected[field]),
            "actual_type": "missing",
            "missing_keys": missing[:7],
        }
    for field, expected_value in expected.items():
        actual_value = actual[field]
        expected_type = safe_type(expected_value)
        actual_type = safe_type(actual_value)
        if expected_type != actual_type:
            return {
                "assertion_name": "golden_record_field",
                "field_path": "record." + field,
                "expected_type": expected_type,
                "actual_type": actual_type,
                "mismatch_kind": "type_mismatch",
            }
        if actual_value != expected_value:
            return {
                "assertion_name": "golden_record_field",
                "field_path": "record." + field,
                "expected_type": expected_type,
                "actual_type": actual_type,
                "mismatch_kind": "value_mismatch",
            }
    extra_count = sum(1 for key in actual if key not in expected)
    if extra_count:
        return {
            "assertion_name": "golden_record_fields",
            "field_path": "record",
            "mismatch_kind": "unexpected_fields",
            "unexpected_key_count": extra_count,
        }
    return None

workspace = Path(os.getenv("ADP_SANDBOX_WORKSPACE", "/workspace"))
project = workspace / "project"
sys.path.insert(0, str(project))
from engine.transformations import process_and_validate_record

schema = json.loads(
    (project / "contracts" / "order_event_v1.json").read_text(encoding="utf-8")
)
passed = 0
for index in range(50):
    source = {
        "event_id": "golden-%03d" % index,
        "order_id": index + 1,
        "user_id": 1000 + index,
        "amount": round((index + 1) * 1.25, 2),
        "currency": "USD",
        "status": "PAID",
        "event_ts": "2026-01-%02dT12:00:00Z" % (index % 28 + 1),
    }
    expected = {
        "event_id": source["event_id"],
        "order_id": source["order_id"],
        "user_id": source["user_id"],
        "amount": source["amount"],
        "currency": "USD",
        "status": "PAID",
        "event_ts": source["event_ts"],
    }
    result = process_and_validate_record(json.dumps(source))
    if not isinstance(result, dict):
        fail(
            "golden_regression",
            assertion_name="result_shape",
            field_path="result",
            expected_type="dict",
            actual_type=safe_type(result),
        )
    if result.get("is_valid") is not True:
        valid_flag = result.get("is_valid")
        fail(
            "golden_regression",
            assertion_name="valid_record_flag",
            field_path="is_valid",
            expected_type="bool",
            actual_type=(
                "missing"
                if "is_valid" not in result
                else safe_type(valid_flag)
            ),
            expected_state="true",
            actual_state=(
                "missing"
                if "is_valid" not in result
                else "false"
                if valid_flag is False
                else "other"
            ),
        )
    mismatch = diagnose_record(expected, result.get("record"))
    if mismatch:
        fail("golden_regression", **mismatch)
    try:
        validate(instance=result["record"], schema=schema)
    except ValidationError as exc:
        path = [
            part
            for part in exc.absolute_path
            if isinstance(part, str) and part in CONTRACT_FIELDS
        ]
        field_path = "record." + ".".join(path) if path else "record"
        validator_name = (
            exc.validator
            if exc.validator
            in {
                "additionalProperties",
                "enum",
                "format",
                "maximum",
                "minimum",
                "required",
                "type",
            }
            else "other"
        )
        fail(
            "quality_assertion",
            assertion_name="contract_validation",
            field_path=field_path,
            actual_type=safe_type(exc.instance),
            validator=validator_name,
        )
    if not result["record"].get("event_id"):
        fail(
            "quality_assertion",
            assertion_name="event_id_present",
            field_path="record.event_id",
            expected_type="str",
            actual_type=safe_type(result["record"].get("event_id")),
        )
    if result["record"]["amount"] < 0:
        fail(
            "quality_assertion",
            assertion_name="non_negative_amount",
            field_path="record.amount",
            expected_type="float",
            actual_type=safe_type(result["record"]["amount"]),
            constraint="minimum:0",
        )
    passed += 1

print(json.dumps({
    "ok": passed == 50,
    "golden_passed": passed,
    "golden_total": 50,
    "sample_test": "unavailable_masked_only",
    "quality_assertions": "passed",
}))
'''


def _function_source(source, function_name):
    tree = ast.parse(source)
    definitions = [
        node
        for node in tree.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        and node.name == function_name
    ]
    if len(definitions) != 1 or isinstance(definitions[0], ast.AsyncFunctionDef):
        raise ValueError(f"Expected one top-level function named {function_name}")
    node = definitions[0]
    return "\n".join(source.splitlines()[node.lineno - 1 : node.end_lineno])


def _replace_function(source, replacement, function_name):
    ast.parse(replacement)
    original_function = _function_source(source, function_name)
    original_lines = source.splitlines()
    replacement_lines = replacement.splitlines()
    start = None
    end = None
    for node in ast.parse(source).body:
        if isinstance(node, ast.FunctionDef) and node.name == function_name:
            start = node.lineno - 1
            end = node.end_lineno
            break
    if start is None or end is None:
        raise ValueError(f"Function {function_name} was not found")
    if not original_function:
        raise ValueError("Original target function is empty")
    return "\n".join(original_lines[:start] + replacement_lines + original_lines[end:]) + "\n"


def _request_source(request):
    proposed = request.get("proposed_code")
    if not isinstance(proposed, str) or not proposed.strip():
        raise ValueError("Sandbox request has no proposed function code")
    original = TRANSFORMATIONS_PATH.read_text(encoding="utf-8")
    return _replace_function(original, proposed, TARGET_FUNCTION)


def _decode_logs(logs):
    if isinstance(logs, bytes):
        return logs.decode("utf-8", errors="replace")
    return str(logs)


def run_verification(
    request,
    image=None,
    docker_client=None,
    timeout_seconds=MAX_TIMEOUT_SECONDS,
):
    image = image or os.getenv("SANDBOX_IMAGE", "")
    if not PINNED_IMAGE_PATTERN.fullmatch(image):
        raise ValueError(
            "SANDBOX_IMAGE must be an immutable image reference ending in "
            "@sha256:<64 lowercase hex characters>"
        )
    if not 0 < timeout_seconds <= MAX_TIMEOUT_SECONDS:
        raise ValueError(f"timeout_seconds must be in [1, {MAX_TIMEOUT_SECONDS}]")
    if docker_client is None:
        import docker

        docker_client = docker.from_env()
    from requests.exceptions import Timeout

    source = _request_source(request)
    with tempfile.TemporaryDirectory(prefix="dataops-sandbox-") as temp_dir:
        workspace = Path(temp_dir)
        project = workspace / "project"
        engine_dir = project / "engine"
        contract_dir = project / "contracts"
        engine_dir.mkdir(parents=True)
        contract_dir.mkdir(parents=True)
        (engine_dir / "__init__.py").write_text("", encoding="utf-8")
        (engine_dir / "transformations.py").write_text(source, encoding="utf-8")
        (contract_dir / "order_event_v1.json").write_text(
            CONTRACT_PATH.read_text(encoding="utf-8"),
            encoding="utf-8",
        )
        (workspace / "verify.py").write_text(HARNESS, encoding="utf-8")
        container = docker_client.containers.run(
            image=image,
            command=["python", "/workspace/verify.py"],
            detach=True,
            network_disabled=True,
            read_only=True,
            tmpfs={"/tmp": "size=64m,noexec,nosuid,nodev"},
            cap_drop=["ALL"],
            security_opt=["no-new-privileges:true"],
            mem_limit="512m",
            nano_cpus=1_000_000_000,
            pids_limit=64,
            user="65534:65534",
            environment={
                "PYTHONDONTWRITEBYTECODE": "1",
                "ADP_SANDBOX_WORKSPACE": "/workspace",
            },
            volumes={
                str(workspace): {
                    "bind": "/workspace",
                    "mode": "ro",
                }
            },
        )
        try:
            try:
                result = container.wait(timeout=timeout_seconds)
            except Timeout:
                container.kill()
                return {
                    "passed": False,
                    "exit_code": None,
                    "report": {"ok": False, "reason": "sandbox_timeout"},
                }
            logs = _decode_logs(container.logs(stdout=True, stderr=True))
            status_code = result.get("StatusCode")
            try:
                report = json.loads(logs.strip().splitlines()[-1])
            except (IndexError, json.JSONDecodeError):
                report = {"ok": False, "reason": "invalid_sandbox_report"}
            return {
                "passed": status_code == 0 and report.get("ok") is True,
                "exit_code": status_code,
                "report": report,
            }
        finally:
            container.remove(force=True)
