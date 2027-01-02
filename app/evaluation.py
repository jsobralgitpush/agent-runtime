import argparse
import asyncio
import json
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any, Literal, Self, TextIO

import httpx
from pydantic import BaseModel, Field, ValidationError, model_validator

from app.models import RunStatus

MAX_EVALUATION_CASES = 1_000


class EvaluationCase(BaseModel):
    id: str = Field(pattern=r"^[a-zA-Z0-9][a-zA-Z0-9._-]{0,119}$")
    inputs: dict[str, Any] = Field(default_factory=dict)
    expected_output: Any
    expected_status: Literal["completed", "failed"] = "completed"
    expected_error_contains: str | None = Field(default=None, min_length=1)

    @model_validator(mode="after")
    def validate_error_expectation(self) -> Self:
        if self.expected_error_contains is not None and self.expected_status != "failed":
            raise ValueError("expected_error_contains requires expected_status='failed'")
        return self


class EvaluationCaseResult(BaseModel):
    id: str
    passed: bool
    run_id: str
    expected_output: Any
    actual_output: Any | None = None
    error: str | None = None


class EvaluationSummary(BaseModel):
    workflow_id: str
    total: int
    passed: int
    failed: int
    cases: list[EvaluationCaseResult]
    skipped: int | None = None


class EvaluationInputCheckResult(BaseModel):
    id: str
    missing_input_keys: list[str]


class EvaluationInputCheckSummary(BaseModel):
    workflow_id: str
    required_input_keys: list[str]
    total: int
    passed: int
    failed: int
    cases: list[EvaluationInputCheckResult]


class _WorkflowInputManifest(BaseModel):
    required_input_keys: list[str]


class _RunResponse(BaseModel):
    id: str
    status: RunStatus
    output: Any | None = None
    error: str | None = None


def _canonical_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True)


def load_evaluation_dataset(path: Path) -> list[EvaluationCase]:
    cases: list[EvaluationCase] = []
    case_ids: set[str] = set()
    with path.open(encoding="utf-8") as dataset:
        for line_number, line in enumerate(dataset, start=1):
            if not line.strip():
                continue
            try:
                case = EvaluationCase.model_validate(json.loads(line))
            except (json.JSONDecodeError, ValidationError) as exc:
                raise ValueError(f"Invalid evaluation case on line {line_number}: {exc}") from exc
            if case.id in case_ids:
                raise ValueError(f"Duplicate evaluation case id on line {line_number}: {case.id}")
            cases.append(case)
            case_ids.add(case.id)
            if len(cases) > MAX_EVALUATION_CASES:
                raise ValueError(f"Evaluation datasets are limited to {MAX_EVALUATION_CASES} cases")
    if not cases:
        raise ValueError("Evaluation dataset must contain at least one case")
    return cases


async def check_dataset_inputs(
    client: httpx.AsyncClient,
    workflow_id: str,
    cases: Sequence[EvaluationCase],
) -> EvaluationInputCheckSummary:
    response = await client.post(f"/v1/workflows/{workflow_id}/validate")
    response.raise_for_status()
    manifest = _WorkflowInputManifest.model_validate(response.json())
    required = sorted(set(manifest.required_input_keys))
    results = [
        EvaluationInputCheckResult(
            id=case.id,
            missing_input_keys=[key for key in required if key not in case.inputs],
        )
        for case in cases
    ]
    failed = sum(bool(result.missing_input_keys) for result in results)
    return EvaluationInputCheckSummary(
        workflow_id=workflow_id,
        required_input_keys=required,
        total=len(results),
        passed=len(results) - failed,
        failed=failed,
        cases=results,
    )


async def evaluate_dataset(
    client: httpx.AsyncClient,
    workflow_id: str,
    cases: Sequence[EvaluationCase],
    *,
    fail_fast: bool = False,
) -> EvaluationSummary:
    results: list[EvaluationCaseResult] = []
    for case in cases:
        response = await client.post(
            f"/v1/workflows/{workflow_id}/runs",
            json={"inputs": case.inputs},
        )
        response.raise_for_status()
        run = _RunResponse.model_validate(response.json())
        error = None
        if run.status != case.expected_status:
            if case.expected_status == "completed":
                error = run.error or f"Run finished with status {run.status.value}"
            else:
                error = f"Expected run status {case.expected_status}, got {run.status.value}"
        elif _canonical_json(run.output) != _canonical_json(case.expected_output):
            error = "Output did not exactly match expected_output"
        elif case.expected_error_contains is not None and (
            run.error is None or case.expected_error_contains not in run.error
        ):
            error = "Run error did not contain expected_error_contains"
        passed = error is None
        results.append(
            EvaluationCaseResult(
                id=case.id,
                passed=passed,
                run_id=run.id,
                expected_output=case.expected_output,
                actual_output=run.output,
                error=error,
            )
        )
        if fail_fast and not passed:
            break

    passed_count = sum(result.passed for result in results)
    return EvaluationSummary(
        workflow_id=workflow_id,
        total=len(results),
        passed=passed_count,
        failed=len(results) - passed_count,
        cases=results,
        skipped=len(cases) - len(results) if fail_fast else None,
    )


def _positive_float(value: str) -> float:
    parsed = float(value)
    if parsed <= 0:
        raise argparse.ArgumentTypeError("must be greater than zero")
    return parsed


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run a JSONL evaluation dataset against an Agent Runtime workflow."
    )
    parser.add_argument("workflow_id", help="ID of the persisted workflow to evaluate")
    parser.add_argument("dataset", type=Path, help="Path to the JSONL evaluation dataset")
    parser.add_argument("--api-url", default="http://localhost:8000", help="Agent Runtime base URL")
    parser.add_argument(
        "--case",
        action="append",
        default=[],
        metavar="ID",
        help="Select an exact case ID; repeat to select multiple cases in dataset order",
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--check-inputs",
        action="store_true",
        help="Check required input keys without creating any workflow runs",
    )
    mode.add_argument(
        "--fail-fast",
        action="store_true",
        help="Stop after the first failed evaluation case and report skipped cases",
    )
    parser.add_argument(
        "--redact-report",
        action="store_true",
        help="Omit output values and error messages from the JSON evaluation report",
    )
    parser.add_argument(
        "--timeout-seconds",
        type=_positive_float,
        default=300.0,
        help="HTTP timeout for each request (default: 300)",
    )
    return parser


async def _run_cli(
    args: argparse.Namespace,
    *,
    transport: httpx.AsyncBaseTransport | None = None,
    output: TextIO = sys.stdout,
) -> int:
    cases = load_evaluation_dataset(args.dataset)
    if args.case:
        selected = set(args.case)
        unknown = sorted(selected - {case.id for case in cases})
        if unknown:
            raise ValueError(f"Unknown evaluation case IDs: {', '.join(map(repr, unknown))}")
        cases = [case for case in cases if case.id in selected]
    summary: EvaluationSummary | EvaluationInputCheckSummary
    async with httpx.AsyncClient(
        base_url=args.api_url.rstrip("/"),
        timeout=args.timeout_seconds,
        transport=transport,
    ) as client:
        if args.check_inputs:
            summary = await check_dataset_inputs(client, args.workflow_id, cases)
        else:
            summary = await evaluate_dataset(
                client, args.workflow_id, cases, fail_fast=args.fail_fast
            )
    exclude = None if args.fail_fast else {"skipped"}
    if args.redact_report and isinstance(summary, EvaluationSummary):
        # Explicitly include only the report fields intended for sharing.
        report = summary.model_dump_json(
            indent=2,
            exclude=exclude,
            include={
                "workflow_id": True,
                "total": True,
                "passed": True,
                "failed": True,
                "skipped": True,
                "cases": {"__all__": {"id", "passed", "run_id"}},
            },
        )
    else:
        report = summary.model_dump_json(indent=2, exclude=exclude)
    print(report, file=output)
    return 0 if summary.failed == 0 else 1


def main() -> None:
    args = _parser().parse_args()
    try:
        exit_code = asyncio.run(_run_cli(args))
    except (OSError, ValueError, httpx.HTTPError) as exc:
        print(f"Evaluation failed: {exc}", file=sys.stderr)
        raise SystemExit(2) from exc
    raise SystemExit(exit_code)
