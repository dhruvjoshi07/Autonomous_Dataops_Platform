import ast
import difflib
import re
from typing import Any, Iterable, List, Optional, Set, Tuple


ALLOWED_IMPORTS = {
    "json",
    "re",
    "datetime",
    "decimal",
    "typing",
    "math",
}
FORBIDDEN_CALLS = {
    "eval",
    "exec",
    "compile",
    "open",
    "__import__",
    "getattr",
    "setattr",
    "delattr",
    "hasattr",
    "vars",
    "globals",
    "locals",
    "breakpoint",
}
PII_NAMES = {
    "email",
    "phone",
    "user_id",
    "address",
    "card_number",
    "raw_data",
    "raw_dict",
    "payload",
    "dlq_event",
}
PII_TEXT_PATTERNS = (
    re.compile(r"(?i)\b[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}\b"),
    re.compile(r"\b(?:\d[ -]*?){13,19}\b"),
    re.compile(r"(?<!\w)\+?\d[\d ().-]{8,}\d(?!\w)"),
)
COMMON_LITERAL_VALUES = {None, True, False, ""}


def _function_node(source: str, function_name: str) -> ast.FunctionDef:
    tree = ast.parse(source)
    functions = [
        node
        for node in tree.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        and node.name == function_name
    ]
    if len(functions) != 1:
        raise ValueError(
            f"Expected exactly one top-level function named {function_name}"
        )
    if len(tree.body) != 1 or len(functions) != 1:
        raise ValueError("Replacement must contain only the target function")
    if isinstance(functions[0], ast.AsyncFunctionDef):
        raise ValueError("Async replacement functions are not supported")
    return functions[0]


def _signature(node: ast.FunctionDef) -> Tuple[str, str, Tuple[str, ...]]:
    return (
        ast.dump(node.args),
        ast.dump(node.returns) if node.returns else "",
        tuple(ast.dump(decorator) for decorator in node.decorator_list),
    )


def _catches_broad_exception(node: Optional[ast.expr]) -> bool:
    if node is None:
        return True
    if isinstance(node, ast.Tuple):
        return any(_catches_broad_exception(item) for item in node.elts)
    if isinstance(node, ast.Name):
        return node.id in {"Exception", "BaseException"}
    return (
        isinstance(node, ast.Attribute)
        and node.attr in {"Exception", "BaseException"}
    )


def _ends_with_error_raise(handler: ast.ExceptHandler) -> bool:
    if not handler.body or not isinstance(handler.body[-1], ast.Raise):
        return False
    exception = handler.body[-1].exc
    return exception is None or (
        isinstance(exception, ast.Call)
        and isinstance(exception.func, ast.Name)
        and exception.func.id == "ValueError"
    )


def _root_name(node: ast.AST) -> Optional[str]:
    while isinstance(node, (ast.Attribute, ast.Subscript)):
        node = node.value
    return node.id if isinstance(node, ast.Name) else None


def _assigned_names(target: ast.AST) -> Iterable[str]:
    if isinstance(target, ast.Name):
        yield target.id
    elif isinstance(target, (ast.Tuple, ast.List)):
        for item in target.elts:
            yield from _assigned_names(item)


def _load_sample_values(value: Any) -> Set[Any]:
    values: Set[Any] = set()
    if isinstance(value, dict):
        for child in value.values():
            values.update(_load_sample_values(child))
    elif isinstance(value, (list, tuple)):
        for child in value:
            values.update(_load_sample_values(child))
    elif value is None or isinstance(value, (str, int, float, bool)):
        values.add(value)
    return values


class _SafetyVisitor(ast.NodeVisitor):
    def __init__(self, protected_globals=()):
        self.errors: List[str] = []
        self.pii_violations: List[str] = []
        self.protected_globals = set(protected_globals)

    def visit_Import(self, node: ast.Import) -> None:
        for alias in node.names:
            if alias.name.split(".", 1)[0] not in ALLOWED_IMPORTS:
                self.errors.append(f"Forbidden import: {alias.name}")
        self.generic_visit(node)

    def visit_ImportFrom(self, node: ast.ImportFrom) -> None:
        module = (node.module or "").split(".", 1)[0]
        if node.level or module not in ALLOWED_IMPORTS:
            self.errors.append(f"Forbidden import: {node.module or '<relative>'}")
        self.generic_visit(node)

    def visit_Call(self, node: ast.Call) -> None:
        name = None
        root = _root_name(node.func)
        if root in self.protected_globals:
            self.errors.append(f"Call through protected global: {root}")
        if isinstance(node.func, ast.Name):
            name = node.func.id
        elif isinstance(node.func, ast.Attribute):
            name = node.func.attr
            if name.startswith("__") or name.endswith("__"):
                self.errors.append(f"Forbidden dunder attribute: {name}")
            if node.func.attr == "info":
                if any(_contains_pii_reference(arg) for arg in node.args):
                    self.pii_violations.append(
                        "logger.info must not receive raw data or PII fields"
                    )

        if name in FORBIDDEN_CALLS:
            self.errors.append(f"Forbidden call: {name}()")

        if name == "print" and any(
            _contains_pii_reference(arg) for arg in node.args
        ):
            self.pii_violations.append(
                "print() must not receive raw data or PII fields"
            )
        self.generic_visit(node)

    def visit_Attribute(self, node: ast.Attribute) -> None:
        if node.attr.startswith("__") or node.attr.endswith("__"):
            self.errors.append(f"Forbidden dunder attribute: {node.attr}")
        self.generic_visit(node)

    def visit_Global(self, node: ast.Global) -> None:
        self.errors.append("Global declarations are forbidden in replacements")

    def visit_Nonlocal(self, node: ast.Nonlocal) -> None:
        self.errors.append("Nonlocal declarations are forbidden in replacements")

    def visit_Name(self, node: ast.Name) -> None:
        if node.id.startswith("__") or node.id.endswith("__"):
            self.errors.append(f"Forbidden dunder name: {node.id}")
        if (
            node.id in self.protected_globals
            and isinstance(node.ctx, (ast.Store, ast.Del))
        ):
            self.errors.append(f"Mutation of protected global: {node.id}")
        self.generic_visit(node)

    def visit_Assign(self, node: ast.Assign) -> None:
        root = _root_name(node.value)
        if root in self.protected_globals:
            for target in node.targets:
                self.protected_globals.update(_assigned_names(target))
        self.generic_visit(node)

    def visit_AnnAssign(self, node: ast.AnnAssign) -> None:
        root = _root_name(node.value) if node.value is not None else None
        if root in self.protected_globals:
            self.protected_globals.update(_assigned_names(node.target))
        self.generic_visit(node)

    def visit_NamedExpr(self, node: ast.NamedExpr) -> None:
        root = _root_name(node.value)
        if root in self.protected_globals:
            self.protected_globals.update(_assigned_names(node.target))
        self.generic_visit(node)

    def visit_Subscript(self, node: ast.Subscript) -> None:
        if (
            isinstance(node.ctx, (ast.Store, ast.Del))
            and _root_name(node.value) in self.protected_globals
        ):
            self.errors.append(
                f"Mutation of protected global: {_root_name(node.value)}"
            )
        self.generic_visit(node)

    def visit_AugAssign(self, node: ast.AugAssign) -> None:
        target = node.target
        if (
            _root_name(target) in self.protected_globals
        ):
            self.errors.append("Mutation of protected global")
        self.generic_visit(node)

    def visit_ExceptHandler(self, node: ast.ExceptHandler) -> None:
        catches_exception = _catches_broad_exception(node.type)
        if catches_exception and not _ends_with_error_raise(node):
            self.errors.append(
                "Bare or broad exception handler must end with a re-raise "
                "or raise ValueError"
            )
        self.generic_visit(node)


def _contains_pii_reference(node: ast.AST) -> bool:
    for child in ast.walk(node):
        if isinstance(child, ast.Name) and child.id.lower() in PII_NAMES:
            return True
        if isinstance(child, ast.Attribute) and child.attr.lower() in PII_NAMES:
            return True
        if isinstance(child, ast.Constant) and isinstance(child.value, str):
            if child.value.lower() in PII_NAMES:
                return True
    return False


def _constant_matches_sample(node: ast.AST, sample_values: Iterable[Any]) -> bool:
    if not isinstance(node, ast.Constant):
        return False
    value = node.value
    if not isinstance(value, (str, int, float, bool)) and value is not None:
        return False
    if value in COMMON_LITERAL_VALUES:
        return False
    try:
        return any(
            type(value) is type(sample) and value == sample
            for sample in sample_values
        )
    except (TypeError, ValueError):
        return False


def validate_replacement(
    original_code: str,
    proposed_code: str,
    function_name: str,
    sample_payload: Any = None,
    protected_globals: Iterable[str] = (),
) -> Tuple[List[str], List[str], int]:
    errors: List[str] = []
    pii_violations: List[str] = []
    try:
        original_function = _function_node(original_code, function_name)
    except (SyntaxError, ValueError) as exc:
        return [f"Original function could not be loaded: {exc}"], [], 0

    try:
        candidate = _function_node(proposed_code, function_name)
    except (SyntaxError, ValueError) as exc:
        return [f"Invalid replacement function: {exc}"], [], 0

    if _signature(original_function) != _signature(candidate):
        errors.append("Replacement changes the target function signature")

    visitor = _SafetyVisitor(protected_globals)
    visitor.visit(candidate)
    errors.extend(visitor.errors)
    pii_violations.extend(visitor.pii_violations)

    sample_values = _load_sample_values(sample_payload)
    for node in ast.walk(candidate):
        if _constant_matches_sample(node, sample_values):
            pii_violations.append(
                f"Hardcoded sample payload value at line {node.lineno}"
            )
    string_literals = [
        node
        for node in ast.walk(candidate)
        if isinstance(node, ast.Constant) and isinstance(node.value, str)
    ]
    for literal in string_literals:
        for match in PII_TEXT_PATTERNS:
            if match.search(literal.value):
                pii_violations.append(
                    f"PII-like literal in code at line {literal.lineno}"
                )

    diff_lines = len(
        list(
            difflib.unified_diff(
                original_code.splitlines(),
                proposed_code.splitlines(),
                lineterm="",
            )
        )
    )
    return sorted(set(errors)), sorted(set(pii_violations)), diff_lines
