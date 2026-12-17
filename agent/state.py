from typing import Any, List, Optional, TypedDict


class SwarmState(TypedDict, total=False):
    fingerprint: str
    lock_token: str
    dlq_event: dict
    masked_payload: Any
    current_code: str
    contract_schema: dict
    error_classification: str
    sanitized_error_message: str
    proposed_code: Optional[str]
    root_cause: str
    change_summary: str
    ast_errors: List[str]
    pii_violations: List[str]
    confidence_score: float
    retry_count: int
    feedback: List[str]
    status: str
    input_stream: str
    semantic_match: Optional[dict]
    sample_values: List[Any]
    diff_lines: int
    used_cached_patch: bool
    attempt: int
    previous_patch: str
    sandbox_feedback: str
