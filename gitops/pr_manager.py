import base64
import difflib
import json
import os
import re
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

from agent.ast_validator import validate_replacement
from sandbox.sandbox_runner import (
    TARGET_FUNCTION,
    TRANSFORMATIONS_PATH,
    _replace_function,
)


FINGERPRINT_PATTERN = re.compile(r"^[0-9a-f]{64}$")
DEFAULT_API_URL = "https://api.github.com"


class GitHubClient:
    def __init__(self, token, api_url=DEFAULT_API_URL):
        if not token:
            raise ValueError("A GitHub token is required")
        self.api_url = api_url.rstrip("/")
        self.token = token

    def request(self, method, path, body=None):
        data = None if body is None else json.dumps(body).encode("utf-8")
        request = urllib.request.Request(
            f"{self.api_url}{path}",
            data=data,
            method=method,
            headers={
                "Accept": "application/vnd.github+json",
                "Authorization": f"Bearer {self.token}",
                "X-GitHub-Api-Version": "2022-11-28",
                "Content-Type": "application/json",
            },
        )
        try:
            with urllib.request.urlopen(request, timeout=20) as response:
                content = response.read()
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                return None
            raise RuntimeError(
                f"GitHub API {method} {path} failed with HTTP {exc.code}"
            ) from exc
        if not content:
            return {}
        return json.loads(content.decode("utf-8"))


def _validate_request(request, verification):
    fingerprint = request.get("fingerprint")
    if not isinstance(fingerprint, str) or not FINGERPRINT_PATTERN.fullmatch(
        fingerprint
    ):
        raise ValueError("A full lowercase SHA-256 fingerprint is required")
    if verification.get("passed") is not True:
        raise ValueError("Only sandbox-passing patches may be sent to GitOps")
    proposed = request.get("proposed_code")
    original = TRANSFORMATIONS_PATH.read_text(encoding="utf-8")
    current_function = _extract_function(original, TARGET_FUNCTION)
    errors, pii, _ = validate_replacement(
        current_function,
        proposed or "",
        TARGET_FUNCTION,
        protected_globals={"ORDER_SCHEMA", "CONTRACT_PATH"},
    )
    if errors or pii:
        raise ValueError(
            "Patch failed final AST/privacy validation: "
            + "; ".join(errors + pii)
        )
    return original, proposed


def _extract_function(source, function_name):
    import ast

    tree = ast.parse(source)
    for node in tree.body:
        if isinstance(node, ast.FunctionDef) and node.name == function_name:
            return "\n".join(source.splitlines()[node.lineno - 1 : node.end_lineno])
    raise ValueError(f"Function {function_name} was not found")


def _diff(original, updated):
    return "".join(
        difflib.unified_diff(
            original.splitlines(keepends=True),
            updated.splitlines(keepends=True),
            fromfile="a/engine/transformations.py",
            tofile="b/engine/transformations.py",
        )
    )


def _pull_request_body(request, verification, patch_diff):
    report = verification.get("report", {})
    summary = {
        "fingerprint": request["fingerprint"],
        "root_cause": request.get("root_cause", ""),
        "confidence": request.get("confidence_score"),
        "ast_audit": "passed",
        "sandbox": report,
        "data_quality": (
            "Contract/schema and data-quality assertions passed"
            if report.get("quality_assertions") == "passed"
            else "Not reported"
        ),
    }
    return (
        "## Autonomous patch verification\n\n"
        f"- Fingerprint: `{summary['fingerprint']}`\n"
        f"- Root cause: {summary['root_cause']}\n"
        f"- Confidence: {summary['confidence']}\n"
        f"- AST/privacy audit: {summary['ast_audit']}\n"
        f"- Sandbox report: `{json.dumps(summary['sandbox'], sort_keys=True)}`\n"
        f"- Data-quality checks: {summary['data_quality']}\n\n"
        "The original failed payload is not included; Phase 4 enforces the "
        "masked-only privacy policy.\n\n"
        "```diff\n"
        f"{patch_diff.rstrip()}\n"
        "```\n"
    )


def create_pull_request(
    request,
    verification,
    github_token=None,
    github_repo=None,
    api_url=DEFAULT_API_URL,
    artifact_dir=None,
):
    original_source, proposed = _validate_request(request, verification)
    updated_source = _replace_function(
        original_source,
        proposed,
        TARGET_FUNCTION,
    )
    patch_diff = _diff(original_source, updated_source)
    branch = f"fix/auto-heal-{request['fingerprint'][:8]}"
    body = _pull_request_body(request, verification, patch_diff)
    token = github_token or os.getenv("GITHUB_TOKEN")
    repo = github_repo or os.getenv("GITHUB_REPO")

    if not token or not repo:
        output_dir = Path(
            artifact_dir
            or os.getenv("GITOPS_ARTIFACT_DIR", "artifacts/gitops")
        )
        output_dir.mkdir(parents=True, exist_ok=True)
        artifact = {
            "branch": branch,
            "fingerprint": request["fingerprint"],
            "pull_request_body": body,
            "patch": patch_diff,
        }
        artifact_path = output_dir / f"{branch.split('/')[-1]}.json"
        artifact_path.write_text(
            json.dumps(artifact, indent=2, sort_keys=True),
            encoding="utf-8",
        )
        return {
            "status": "LOCAL_ARTIFACT",
            "branch": branch,
            "artifact_path": str(artifact_path.resolve()),
            "pr_url": "",
        }

    if not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", repo):
        raise ValueError("GITHUB_REPO must have the owner/repository format")
    owner, repository = repo.split("/", 1)
    client = GitHubClient(token, api_url)
    base_path = f"/repos/{repo}"
    repository_info = client.request("GET", base_path)
    if not repository_info:
        raise RuntimeError("GitHub repository could not be found")
    base_branch = repository_info["default_branch"]
    encoded_branch = urllib.parse.quote(branch, safe="/")
    encoded_base = urllib.parse.quote(base_branch, safe="")
    pulls = client.request(
        "GET",
        f"{base_path}/pulls?state=open&head={owner}:{branch}&base={encoded_base}",
    )
    existing_pr = pulls[0] if pulls else None
    ref = client.request(
        "GET",
        f"{base_path}/git/ref/heads/{encoded_branch}",
    )
    if ref is None:
        base_ref = client.request(
            "GET",
            f"{base_path}/git/ref/heads/{encoded_base}",
        )
        if base_ref is None:
            raise RuntimeError("GitHub base branch ref was not found")
        client.request(
            "POST",
            f"{base_path}/git/refs",
            {
                "ref": f"refs/heads/{branch}",
                "sha": base_ref["object"]["sha"],
            },
        )

    file_path = urllib.parse.quote("engine/transformations.py", safe="/")
    current_file = client.request(
        "GET",
        f"{base_path}/contents/{file_path}?ref={urllib.parse.quote(branch, safe='/')}",
    )
    if not current_file:
        raise RuntimeError("GitHub transformation file could not be read")
    remote_source = base64.b64decode(current_file["content"]).decode("utf-8")
    remote_function = _extract_function(remote_source, TARGET_FUNCTION)
    remote_errors, remote_pii, _ = validate_replacement(
        remote_function,
        proposed,
        TARGET_FUNCTION,
        protected_globals={"ORDER_SCHEMA", "CONTRACT_PATH"},
    )
    if remote_errors or remote_pii:
        raise ValueError(
            "Patch is incompatible with the GitHub branch: "
            + "; ".join(remote_errors + remote_pii)
        )
    updated_remote_source = _replace_function(
        remote_source,
        proposed,
        TARGET_FUNCTION,
    )
    body = _pull_request_body(
        request,
        verification,
        _diff(remote_source, updated_remote_source),
    )
    if updated_remote_source != remote_source:
        client.request(
            "PUT",
            f"{base_path}/contents/{file_path}",
            {
                "message": f"fix: heal {request['fingerprint'][:8]} transformation",
                "content": base64.b64encode(
                    updated_remote_source.encode("utf-8")
                ).decode("ascii"),
                "sha": current_file["sha"],
                "branch": branch,
            },
        )

    if existing_pr:
        pull = client.request(
            "PATCH",
            f"{base_path}/pulls/{existing_pr['number']}",
            {"body": body},
        )
        return {
            "status": "PR_UPDATED",
            "branch": branch,
            "pr_url": pull["html_url"],
        }
    pull = client.request(
        "POST",
        f"{base_path}/pulls",
        {
            "title": f"fix: heal {request['fingerprint'][:8]} transformation",
            "head": branch,
            "base": base_branch,
            "body": body,
        },
    )
    return {
        "status": "PR_OPENED",
        "branch": branch,
        "pr_url": pull["html_url"],
    }
