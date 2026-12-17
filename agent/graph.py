import json
import os
import re
import time
from pathlib import Path
from typing import Callable, Optional

from langgraph.graph import END, START, StateGraph

from agent.ast_validator import validate_replacement
from agent.prompts import (
    AUTHOR_SYSTEM_PROMPT,
    JUDGE_SYSTEM_PROMPT,
    build_reflexion_prompt,
)
from agent.state import SwarmState


ROOT_DIR = Path(__file__).resolve().parents[1]
TRANSFORMATIONS_PATH = ROOT_DIR / "engine" / "transformations.py"
CONTRACT_PATH = ROOT_DIR / "contracts" / "order_event_v1.json"
TARGET_FUNCTION = "process_and_validate_record"
SANDBOX_RETRY_STREAM = os.getenv(
    "SANDBOX_RETRY_STREAM",
    "sandbox_retry_requests",
)
MAX_REFLEXION_ATTEMPTS = int(os.getenv("MAX_REFLEXION_ATTEMPTS", "2"))
if MAX_REFLEXION_ATTEMPTS < 0:
    raise ValueError("MAX_REFLEXION_ATTEMPTS must be non-negative")
PROTECTED_GLOBALS = {"ORDER_SCHEMA", "CONTRACT_PATH"}
MAX_RETRIES = 3
CONFIDENCE_THRESHOLD = 0.80
PII_FIELD_NAMES = {
    "email",
    "phone",
    "user_id",
    "address",
    "card_number",
    "password",
    "token",
    "secret",
}
EMAIL_PATTERN = re.compile(r"(?i)\b[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}\b")
PHONE_PATTERN = re.compile(r"(?<!\w)\+?\d[\d ().-]{8,}\d(?!\w)")


def _walk_values(value):
    if isinstance(value, dict):
        for item in value.values():
            yield from _walk_values(item)
    elif isinstance(value, (list, tuple)):
        for item in value:
            yield from _walk_values(item)
    else:
        yield value


def _mask_value(value):
    if isinstance(value, dict):
        return {key: _mask_value(child) for key, child in value.items()}
    if isinstance(value, list):
        return [_mask_value(child) for child in value]
    if isinstance(value, bool):
        return "<BOOL_MASKED>"
    if isinstance(value, (int, float)):
        return "<NUM_MASKED>"
    if value is None:
        return None
    return "<STR_MASKED>"


def _mask_payload(value):
    if isinstance(value, dict):
        result = {}
        for key, child in value.items():
            if str(key).lower() in PII_FIELD_NAMES:
                result[key] = "<PII_MASKED>"
            else:
                result[key] = _mask_payload(child)
        return result
    if isinstance(value, list):
        return [_mask_payload(child) for child in value]
    return _mask_value(value)


def _collect_sample_values(value):
    result = []
    for item in _walk_values(value):
        if item is None or isinstance(item, (str, int, float, bool)):
            result.append(item)
    return result


def _redact_error_message(message):
    redacted = EMAIL_PATTERN.sub("<EMAIL_REDACTED>", str(message))
    return PHONE_PATTERN.sub("<PHONE_REDACTED>", redacted)


def _redact_sample_values(message, raw_data):
    redacted = _redact_error_message(message)
    values = set()
    for value in _collect_sample_values(raw_data):
        if isinstance(value, str) and len(value) >= 3:
            values.add(value)
        elif isinstance(value, (int, float)) and not isinstance(value, bool):
            rendered = str(value)
            if len(rendered) >= 2:
                values.add(rendered)
    for value in sorted(values, key=len, reverse=True):
        redacted = re.sub(
            rf"(?<![\w.]){re.escape(value)}(?![\w.])",
            "<VALUE_REDACTED>",
            redacted,
            flags=re.I,
        )
    return redacted


def _classify(event):
    category = str(event.get("error_category", "")).upper()
    if category == "CORRUPT_JSON" or isinstance(event.get("raw_data"), str):
        return "CORRUPT_UNRECOVERABLE"
    if category.startswith("SEMANTIC_"):
        return "SEMANTIC_RULE"
    raw_data = event.get("raw_data")
    if isinstance(raw_data, dict) and any(
        value is None for value in raw_data.values()
    ):
        return "SEMANTIC_RULE"
    if "amount must be" in str(event.get("error_message", "")).lower():
        return "SEMANTIC_RULE"
    return "SCHEMA_DRIFT"


def _extract_target_function(source):
    import ast

    tree = ast.parse(source)
    node = next(
        (
            item
            for item in tree.body
            if isinstance(item, ast.FunctionDef)
            and item.name == TARGET_FUNCTION
        ),
        None,
    )
    if node is None:
        raise ValueError(f"{TARGET_FUNCTION} was not found in transformations.py")
    lines = source.splitlines()
    return "\n".join(lines[node.lineno - 1 : node.end_lineno])


def _default_llm():
    from google import genai

    api_key = os.getenv("GOOGLE_API_KEY")
    if not api_key:
        raise RuntimeError("Set GOOGLE_API_KEY to run the Phase 4 Gemini worker")
    return GeminiModel(
        genai.Client(api_key=api_key),
        model_name=os.getenv("GEMINI_MODEL", "gemini-3.5-flash-lite"),
    )


class GeminiModel:
    def __init__(self, client, model_name):
        self.client = client
        self.model_name = model_name
        self.last_usage = {}

    def _generate_json(self, system_instruction, prompt):
        from google.genai import types

        response = self.client.models.generate_content(
            model=self.model_name,
            contents=prompt,
            config=types.GenerateContentConfig(
                system_instruction=system_instruction,
                temperature=0.1,
                response_mime_type="application/json",
            ),
        )
        usage = getattr(response, "usage_metadata", None)
        self.last_usage = {
            "prompt_tokens": getattr(usage, "prompt_token_count", 0) or 0,
            "completion_tokens": getattr(usage, "candidates_token_count", 0) or 0,
        }
        try:
            return json.loads(response.text)
        except (TypeError, json.JSONDecodeError) as exc:
            raise ValueError("Gemini returned invalid JSON") from exc

    def author(self, state):
        prompt = json.dumps(
            {
                "function_name": TARGET_FUNCTION,
                "current_function": state["current_code"],
                "contract": state["contract_schema"],
                "masked_payload": state["masked_payload"],
                "error_message": state["sanitized_error_message"],
                "error_classification": state["error_classification"],
                "review_feedback": state.get("feedback", []),
            },
            sort_keys=True,
        )
        if state.get("attempt", 0) > 0:
            prompt = build_reflexion_prompt(
                prompt,
                state.get("previous_patch", ""),
                state.get("sandbox_feedback", ""),
                state["attempt"],
            )
        result = self._generate_json(AUTHOR_SYSTEM_PROMPT, prompt)
        if not isinstance(result, dict) or not all(
            isinstance(result.get(key), str)
            for key in ("updated_code", "root_cause", "change_summary")
        ):
            raise ValueError("Patch author response did not match the JSON schema")
        return result

    def judge(self, state):
        prompt = json.dumps(
            {
                "function_name": TARGET_FUNCTION,
                "current_function": state["current_code"],
                "proposed_code": state["proposed_code"],
                "contract": state["contract_schema"],
                "error_message": state["sanitized_error_message"],
                "classification": state["error_classification"],
                "retry_count": state["retry_count"],
            },
            sort_keys=True,
        )
        result = self._generate_json(JUDGE_SYSTEM_PROMPT, prompt)
        score = result.get("score") if isinstance(result, dict) else None
        if isinstance(score, bool) or not isinstance(score, (int, float)):
            raise ValueError("Confidence judge must return a numeric score")
        if not 0 <= score <= 1:
            raise ValueError("Confidence score must be within [0.0, 1.0]")
        return float(score)


def build_graph(
    author: Optional[Callable[[SwarmState], dict]] = None,
    judge: Optional[Callable[[SwarmState], float]] = None,
    telemetry: Optional[Callable[[dict], None]] = None,
):
    llm = None

    def get_author():
        nonlocal llm
        if author is not None:
            return author
        if llm is None:
            llm = _default_llm()
        return llm.author

    def get_judge():
        nonlocal llm
        if judge is not None:
            return judge
        if llm is None:
            llm = _default_llm()
        return llm.judge

    def triage(state: SwarmState):
        event = state["dlq_event"]
        raw_data = event.get("raw_data")
        structured_sample = raw_data if isinstance(raw_data, (dict, list)) else {}
        sample_values = _collect_sample_values(structured_sample)
        masked = _mask_payload(structured_sample)

        source = TRANSFORMATIONS_PATH.read_text(encoding="utf-8")
        contract = json.loads(CONTRACT_PATH.read_text(encoding="utf-8"))
        raw_message = str(event.get("error_message", ""))
        return {
            "masked_payload": masked,
            "sample_values": sample_values,
            "current_code": _extract_target_function(source),
            "contract_schema": contract,
            "error_classification": _classify(event),
            "sanitized_error_message": _redact_sample_values(
                raw_message,
                structured_sample,
            ),
            "proposed_code": (
                state.get("proposed_code")
                if state.get("used_cached_patch")
                else None
            ),
            "root_cause": "",
            "change_summary": "",
            "ast_errors": [],
            "pii_violations": [],
            "confidence_score": 0.0,
            "feedback": [],
            "status": "TRIAGED",
        }

    def author_node(state: SwarmState):
        if state["error_classification"] == "CORRUPT_UNRECOVERABLE":
            return {
                "status": "DROP_TO_DLQ",
                "proposed_code": None,
                "ast_errors": [],
                "pii_violations": [],
            }
        try:
            authored = get_author()(state)
        except ValueError as exc:
            return {
                "proposed_code": "",
                "root_cause": "",
                "change_summary": "",
                "feedback": [f"Invalid author response: {exc}"],
                "status": "AUTHORED",
            }
        if not isinstance(authored.get("updated_code"), str):
            raise ValueError("Patch author must return updated_code as a string")
        raw_data = state["dlq_event"].get("raw_data", {})
        return {
            "proposed_code": authored["updated_code"],
            "root_cause": _redact_sample_values(
                authored.get("root_cause", ""),
                raw_data,
            ),
            "change_summary": _redact_sample_values(
                authored.get("change_summary", ""),
                raw_data,
            ),
            "status": "AUTHORED",
        }

    def audit_node(state: SwarmState):
        if state["status"] == "DROP_TO_DLQ":
            return {"ast_errors": [], "pii_violations": []}
        errors, pii_violations, diff_lines = validate_replacement(
            state["current_code"],
            state["proposed_code"] or "",
            TARGET_FUNCTION,
            sample_payload=state.get("sample_values", []),
            protected_globals=PROTECTED_GLOBALS,
        )
        return {
            "ast_errors": errors,
            "pii_violations": pii_violations,
            "diff_lines": diff_lines,
            "status": "AUDITED" if not errors and not pii_violations else "NEEDS_RETRY",
        }

    def judge_node(state: SwarmState):
        if state["status"] == "DROP_TO_DLQ":
            return {
                "confidence_score": 1.0,
                "status": "DROP_TO_DLQ",
            }
        if state["ast_errors"] or state["pii_violations"]:
            retry_count = state["retry_count"] + 1
            status = "ESCALATE_HUMAN" if retry_count >= MAX_RETRIES else "NEEDS_RETRY"
            feedback = state["ast_errors"] + state["pii_violations"]
            return {
                "retry_count": retry_count,
                "confidence_score": 0.0,
                "feedback": feedback,
                "status": status,
            }

        base_score = (
            1.0
            if state.get("used_cached_patch")
            else get_judge()(state)
        )
        score = float(base_score)
        if state.get("diff_lines", 0) > 25:
            score -= 0.15
        if state["retry_count"] > 1:
            score -= 0.05 * state["retry_count"]
        score = max(0.0, min(1.0, score))
        if score >= CONFIDENCE_THRESHOLD:
            status = "READY_FOR_SANDBOX"
            retry_count = state["retry_count"]
            feedback = state.get("feedback", [])
        else:
            retry_count = state["retry_count"] + 1
            status = "ESCALATE_HUMAN" if retry_count >= MAX_RETRIES else "NEEDS_RETRY"
            feedback = [f"Confidence {score:.2f} is below {CONFIDENCE_THRESHOLD:.2f}"]
        return {
            "confidence_score": score,
            "retry_count": retry_count,
            "status": status,
            "feedback": feedback,
        }

    def instrument(name, node):
        def wrapped(state):
            started_at = time.perf_counter()
            try:
                update = node(state)
            except Exception as exc:
                if telemetry is not None:
                    telemetry(
                        {
                            "node": name,
                            "latency_ms": round(
                                (time.perf_counter() - started_at) * 1000,
                                2,
                            ),
                            "success": False,
                            "error_type": type(exc).__name__,
                            "retry_count": state.get("retry_count", 0),
                            "confidence_score": state.get(
                                "confidence_score",
                                0.0,
                            ),
                            "ast_reasons": state.get("ast_errors", []),
                            "pii_reasons": state.get("pii_violations", []),
                            "token_usage": (
                                dict(getattr(llm, "last_usage", {}))
                                if name in {"author", "judge"}
                                else {}
                            ),
                        }
                    )
                raise
            if telemetry is not None:
                telemetry(
                    {
                        "node": name,
                        "latency_ms": round(
                            (time.perf_counter() - started_at) * 1000,
                            2,
                        ),
                        "success": True,
                        "status": update.get(
                            "status",
                            state.get("status", ""),
                        ),
                        "retry_count": update.get(
                            "retry_count",
                            state.get("retry_count", 0),
                        ),
                        "confidence_score": update.get(
                            "confidence_score",
                            state.get("confidence_score", 0.0),
                        ),
                        "ast_reasons": update.get(
                            "ast_errors",
                            state.get("ast_errors", []),
                        ),
                        "pii_reasons": update.get(
                            "pii_violations",
                            state.get("pii_violations", []),
                        ),
                        "token_usage": (
                            dict(getattr(llm, "last_usage", {}))
                            if name in {"author", "judge"}
                            else {}
                        ),
                    }
                )
            return update

        return wrapped

    def after_triage(state: SwarmState):
        if state.get("used_cached_patch"):
            return "audit"
        return "author"

    def after_author(state: SwarmState):
        if state["status"] == "DROP_TO_DLQ":
            return "judge"
        return "audit"

    def after_judge(state: SwarmState):
        if state["status"] in {
            "READY_FOR_SANDBOX",
            "ESCALATE_HUMAN",
            "DROP_TO_DLQ",
        }:
            return END
        return "author"

    graph = StateGraph(SwarmState)
    graph.add_node("triage", instrument("triage", triage))
    graph.add_node("author", instrument("author", author_node))
    graph.add_node("audit", instrument("auditor", audit_node))
    graph.add_node("judge", instrument("judge", judge_node))
    graph.add_edge(START, "triage")
    graph.add_conditional_edges(
        "triage",
        after_triage,
        {"audit": "audit", "author": "author"},
    )
    graph.add_conditional_edges(
        "author",
        after_author,
        {"audit": "audit", "judge": "judge"},
    )
    graph.add_edge("audit", "judge")
    graph.add_conditional_edges(
        "judge",
        after_judge,
        {"author": "author", END: END},
    )
    return graph.compile()


def initial_state(message: dict, input_stream: str) -> SwarmState:
    if input_stream not in {
        "diagnostic_requests",
        "patch_reuse_requests",
        SANDBOX_RETRY_STREAM,
    }:
        raise ValueError(f"Unsupported Phase 3 stream: {input_stream}")
    event = message.get("event")
    if not isinstance(event, dict):
        raise ValueError("Stream request must contain an event object")
    fingerprint = message.get("fingerprint")
    lock_token = message.get("lock_token")
    if not isinstance(fingerprint, str) or not fingerprint:
        raise ValueError("Stream request requires a fingerprint")
    if not isinstance(lock_token, str) or not lock_token:
        raise ValueError("Stream request requires its lock token")

    attempt = message.get("attempt", 0)
    if isinstance(attempt, bool) or not isinstance(attempt, int) or attempt < 0:
        raise ValueError("Stream request attempt must be a non-negative integer")
    if input_stream == SANDBOX_RETRY_STREAM and attempt < 1:
        raise ValueError("Sandbox retry request attempt must be at least one")
    if input_stream == SANDBOX_RETRY_STREAM and attempt > MAX_REFLEXION_ATTEMPTS:
        raise ValueError("Sandbox retry request exceeded the configured attempt limit")
    previous_patch = message.get("previous_patch", "")
    sandbox_feedback = message.get("sandbox_feedback", "")
    if input_stream == SANDBOX_RETRY_STREAM and (
        not isinstance(previous_patch, str)
        or not previous_patch.strip()
        or not isinstance(sandbox_feedback, str)
        or not sandbox_feedback.strip()
    ):
        raise ValueError("Sandbox retry request requires patch and feedback")

    semantic_match = message.get("semantic_match")
    cached_patch = (
        semantic_match.get("patch_code")
        if isinstance(semantic_match, dict)
        else None
    )
    if input_stream == "patch_reuse_requests" and not cached_patch:
        raise ValueError("Patch reuse request is missing semantic_match.patch_code")
    if cached_patch:
        event = dict(event)
        event["error_category"] = event.get("error_category", "SCHEMA_DRIFT")
        event["error_message"] = event.get("error_message", "Known semantic fix")

    return SwarmState(
        fingerprint=fingerprint,
        lock_token=lock_token,
        dlq_event=event,
        retry_count=0,
        attempt=attempt,
        previous_patch=previous_patch,
        sandbox_feedback=sandbox_feedback,
        status="QUEUED",
        input_stream=input_stream,
        semantic_match=semantic_match,
        proposed_code=cached_patch,
        used_cached_patch=bool(cached_patch),
    )


def run_swarm(message: dict, input_stream: str, workflow=None, telemetry=None):
    state = initial_state(message, input_stream)
    workflow = workflow or build_graph(telemetry=telemetry)
    return workflow.invoke(state)
