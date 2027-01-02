import json
import sys
from io import StringIO
from pathlib import Path

import httpx
import pytest

from app.evaluation import (
    EvaluationCase,
    _canonical_json,
    _parser,
    _run_cli,
    evaluate_dataset,
    load_evaluation_dataset,
    main,
)


def test_canonical_json_is_order_independent_but_type_sensitive() -> None:
    assert _canonical_json({"a": 1, "b": 2}) == _canonical_json({"b": 2, "a": 1})
    assert _canonical_json(True) != _canonical_json(1)


def test_load_evaluation_dataset_validates_jsonl_and_unique_ids(tmp_path: Path) -> None:
    dataset = tmp_path / "evaluation.jsonl"
    dataset.write_text(
        '\n{"id":"object-output","inputs":{"topic":"reliability"},"expected_output":{"score":1}}\n',
        encoding="utf-8",
    )

    cases = load_evaluation_dataset(dataset)
    assert cases == [
        EvaluationCase(
            id="object-output",
            inputs={"topic": "reliability"},
            expected_output={"score": 1},
        )
    ]

    dataset.write_text(
        '{"id":"duplicate","expected_output":"one"}\n{"id":"duplicate","expected_output":"two"}\n',
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="Duplicate evaluation case id on line 2"):
        load_evaluation_dataset(dataset)


async def test_evaluate_dataset_reports_exact_matches_and_failures() -> None:
    requests: list[dict[str, object]] = []

    async def respond(request: httpx.Request) -> httpx.Response:
        payload: dict[str, object] = json.loads(request.content)
        requests.append(payload)
        topic = payload["inputs"]["topic"]  # type: ignore[index]
        return httpx.Response(
            201,
            json={
                "id": f"run-{topic}",
                "status": "completed",
                "output": {"answer": topic},
                "error": None,
            },
        )

    cases = [
        EvaluationCase(
            id="passes",
            inputs={"topic": "expected"},
            expected_output={"answer": "expected"},
        ),
        EvaluationCase(
            id="fails",
            inputs={"topic": "actual"},
            expected_output={"answer": "different"},
        ),
    ]
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(respond), base_url="http://runtime.test"
    ) as client:
        summary = await evaluate_dataset(client, "workflow-1", cases)

    assert requests == [
        {"inputs": {"topic": "expected"}},
        {"inputs": {"topic": "actual"}},
    ]
    assert summary.workflow_id == "workflow-1"
    assert summary.total == 2
    assert summary.passed == 1
    assert summary.failed == 1
    assert summary.cases[0].passed is True
    assert summary.cases[1].passed is False
    assert summary.cases[1].actual_output == {"answer": "actual"}
    assert summary.cases[1].error == "Output did not exactly match expected_output"


async def test_evaluate_dataset_can_expect_failed_runs(
    tmp_path: Path, client: httpx.AsyncClient
) -> None:
    created = await client.post(
        "/v1/workflows",
        json={
            "name": "Uppercase input validation",
            "definition": {
                "steps": [
                    {"key": "upper", "type": "tool", "tool": "uppercase", "input": "${input.text}"}
                ]
            },
        },
    )
    assert created.status_code == 201
    dataset = tmp_path / "negative.jsonl"
    dataset.write_text(
        '{"id":"expected-failure","inputs":{"text":1},'
        '"expected_status":"failed","expected_output":null,'
        '"expected_error_contains":"uppercase expects a string"}\n'
        '{"id":"unexpected-success","inputs":{"text":"hi"},'
        '"expected_status":"failed","expected_output":"HI"}\n'
        '{"id":"wrong-output","inputs":{"text":1},'
        '"expected_status":"failed","expected_output":"HI"}\n'
        '{"id":"wrong-error","inputs":{"text":1},'
        '"expected_status":"failed","expected_output":null,'
        '"expected_error_contains":"Uppercase expects a string"}\n',
        encoding="utf-8",
    )

    summary = await evaluate_dataset(client, created.json()["id"], load_evaluation_dataset(dataset))

    assert (summary.total, summary.passed, summary.failed) == (4, 1, 3)
    assert [case.error for case in summary.cases] == [
        None,
        "Expected run status failed, got completed",
        "Output did not exactly match expected_output",
        "Run error did not contain expected_error_contains",
    ]


async def test_expected_error_does_not_match_missing_error() -> None:
    def respond(_: httpx.Request) -> httpx.Response:
        return httpx.Response(201, json={"id": "run-1", "status": "failed"})

    case = EvaluationCase(
        id="negative",
        expected_status="failed",
        expected_output=None,
        expected_error_contains="missing input",
    )
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(respond), base_url="http://runtime.test"
    ) as client:
        summary = await evaluate_dataset(client, "workflow-1", [case])
    assert summary.failed == 1
    assert summary.cases[0].error == "Run error did not contain expected_error_contains"


@pytest.mark.parametrize(
    "fields",
    [
        {"expected_error_contains": "not allowed for completed"},
        {"expected_status": "failed", "expected_error_contains": ""},
    ],
)
def test_dataset_rejects_invalid_error_expectations(tmp_path: Path, fields: dict[str, str]) -> None:
    dataset = tmp_path / "invalid-error.jsonl"
    dataset.write_text(
        json.dumps({"id": "case", "expected_output": None, **fields}), encoding="utf-8"
    )
    with pytest.raises(ValueError, match="Invalid evaluation case on line 1"):
        load_evaluation_dataset(dataset)


def test_evaluation_dataset_rejects_nonterminal_expected_status(tmp_path: Path) -> None:
    dataset = tmp_path / "negative.jsonl"
    dataset.write_text(
        '{"id":"case","expected_status":"waiting","expected_output":null}\n',
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match=r"Invalid evaluation case on line 1:.*\nexpected_status"):
        load_evaluation_dataset(dataset)


async def test_cli_prints_json_and_returns_one_for_a_mismatch(tmp_path: Path) -> None:
    dataset = tmp_path / "evaluation.jsonl"
    dataset.write_text(
        '{"id":"case-1","inputs":{"value":"actual"},"expected_output":"expected"}\n',
        encoding="utf-8",
    )

    async def respond(_: httpx.Request) -> httpx.Response:
        return httpx.Response(
            201,
            json={"id": "run-1", "status": "completed", "output": "actual", "error": None},
        )

    args = _parser().parse_args(["workflow-1", str(dataset), "--api-url", "http://runtime.test"])
    output = StringIO()
    exit_code = await _run_cli(
        args,
        transport=httpx.MockTransport(respond),
        output=output,
    )

    assert exit_code == 1
    assert json.loads(output.getvalue())["failed"] == 1


@pytest.mark.parametrize("outcome", ["mismatch", "failed", "all-pass"])
async def test_cli_fail_fast_reports_only_attempted_cases(tmp_path: Path, outcome: str) -> None:
    dataset = tmp_path / "evaluation.jsonl"
    dataset.write_text(
        "".join(
            json.dumps({"id": key, "inputs": {"text": key}, "expected_output": key}) + "\n"
            for key in ("exclude", "first", "second", "third")
        ),
        encoding="utf-8",
    )
    calls: list[str] = []

    def respond(request: httpx.Request) -> httpx.Response:
        key = json.loads(request.content)["inputs"]["text"]
        calls.append(key)
        run = {"id": f"run-{key}", "status": "completed", "output": key}
        if key == "second" and outcome == "mismatch":
            run["output"] = "not expected"
        elif key == "second" and outcome == "failed":
            run["status"] = "failed"
        return httpx.Response(201, json=run)

    args = _parser().parse_args(
        [
            "workflow-1",
            str(dataset),
            "--fail-fast",
            "--redact-report",
            "--case",
            "third",
            "--case",
            "second",
            "--case",
            "first",
        ]
    )
    output = StringIO()
    code = await _run_cli(args, transport=httpx.MockTransport(respond), output=output)

    failed = outcome != "all-pass"
    expected = ["first", "second"] if failed else ["first", "second", "third"]
    assert code == int(failed)
    assert calls == expected
    assert json.loads(output.getvalue()) == {
        "workflow_id": "workflow-1",
        "total": len(expected),
        "passed": len(expected) - int(failed),
        "failed": int(failed),
        "skipped": int(failed),
        "cases": [
            {"id": key, "passed": not (key == "second" and failed), "run_id": f"run-{key}"}
            for key in expected
        ],
    }


def test_fail_fast_cannot_be_combined_with_input_check(tmp_path: Path) -> None:
    with pytest.raises(SystemExit) as raised:
        _parser().parse_args(
            ["workflow-1", str(tmp_path / "evaluation.jsonl"), "--check-inputs", "--fail-fast"]
        )
    assert raised.value.code == 2


@pytest.mark.parametrize("redact_report", [False, True])
async def test_cli_can_redact_output_values_and_run_errors(
    tmp_path: Path, redact_report: bool
) -> None:
    dataset = tmp_path / "evaluation.jsonl"
    dataset.write_text(
        '{"id":"matching","inputs":{"fail":false},"expected_output":{"value":"private match"}}\n'
        '{"id":"failed","inputs":{"fail":true},"expected_output":"private expected"}\n',
        encoding="utf-8",
    )

    def respond(request: httpx.Request) -> httpx.Response:
        if json.loads(request.content)["inputs"]["fail"]:
            return httpx.Response(
                201,
                json={"id": "run-2", "status": "failed", "error": "private error"},
            )
        return httpx.Response(
            201,
            json={"id": "run-1", "status": "completed", "output": {"value": "private match"}},
        )

    argv = ["workflow-1", str(dataset)]
    if redact_report:
        argv.append("--redact-report")
    output = StringIO()
    code = await _run_cli(
        _parser().parse_args(argv), transport=httpx.MockTransport(respond), output=output
    )

    assert code == 1
    report = json.loads(output.getvalue())
    cases = report.pop("cases")
    assert report == {"workflow_id": "workflow-1", "total": 2, "passed": 1, "failed": 1}
    public_cases = [
        {"id": "matching", "passed": True, "run_id": "run-1"},
        {"id": "failed", "passed": False, "run_id": "run-2"},
    ]
    if redact_report:
        assert cases == public_cases
        assert "private" not in output.getvalue()
    else:
        assert cases == [
            {
                **public_cases[0],
                "expected_output": {"value": "private match"},
                "actual_output": {"value": "private match"},
                "error": None,
            },
            {
                **public_cases[1],
                "expected_output": "private expected",
                "actual_output": None,
                "error": "private error",
            },
        ]


@pytest.mark.parametrize("include_missing_case", [True, False])
async def test_cli_checks_input_keys_without_creating_runs(
    tmp_path: Path, include_missing_case: bool
) -> None:
    dataset = tmp_path / "evaluation.jsonl"
    cases = ['{"id":"complete","inputs":{"topic":null,"locale":false},"expected_output":"private"}']
    if include_missing_case:
        cases.append('{"id":"incomplete","inputs":{"extra":"private"},"expected_output":"private"}')
    dataset.write_text("\n".join(cases), encoding="utf-8")
    requests: list[tuple[str, str, bytes]] = []

    def respond(request: httpx.Request) -> httpx.Response:
        requests.append((request.method, request.url.path, request.content))
        return httpx.Response(200, json={"required_input_keys": ["topic", "locale"]})

    args = _parser().parse_args(["workflow-1", str(dataset), "--check-inputs", "--redact-report"])
    output = StringIO()
    code = await _run_cli(args, transport=httpx.MockTransport(respond), output=output)

    assert requests == [("POST", "/v1/workflows/workflow-1/validate", b"")]
    assert code == int(include_missing_case)
    expected_cases = [{"id": "complete", "missing_input_keys": []}]
    if include_missing_case:
        expected_cases.append({"id": "incomplete", "missing_input_keys": ["locale", "topic"]})
    assert json.loads(output.getvalue()) == {
        "workflow_id": "workflow-1",
        "required_input_keys": ["locale", "topic"],
        "total": len(cases),
        "passed": 1,
        "failed": int(include_missing_case),
        "cases": expected_cases,
    }
    assert "private" not in output.getvalue()


async def test_cli_does_not_run_cases_if_input_manifest_request_fails(tmp_path: Path) -> None:
    dataset = tmp_path / "evaluation.jsonl"
    dataset.write_text('{"id":"case-1","expected_output":null}\n', encoding="utf-8")

    def respond(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/v1/workflows/workflow-1/validate"
        return httpx.Response(404)

    args = _parser().parse_args(["workflow-1", str(dataset), "--check-inputs"])
    output = StringIO()
    with pytest.raises(httpx.HTTPStatusError):
        await _run_cli(args, transport=httpx.MockTransport(respond), output=output)
    assert output.getvalue() == ""


@pytest.mark.parametrize("check_inputs", [False, True])
async def test_cli_selects_cases_in_dataset_order(tmp_path: Path, check_inputs: bool) -> None:
    dataset = tmp_path / "selected.jsonl"
    dataset.write_text(
        '{"id":"first","inputs":{"text":"one"},"expected_output":"one"}\n'
        '{"id":"skip","expected_output":null}\n'
        '{"id":"last","inputs":{"text":"two"},"expected_output":"two"}\n',
        encoding="utf-8",
    )
    calls: list[tuple[str, bytes]] = []

    def respond(request: httpx.Request) -> httpx.Response:
        calls.append((request.url.path, request.content))
        if request.url.path.endswith("/validate"):
            return httpx.Response(200, json={"required_input_keys": ["text"]})
        value = json.loads(request.content)["inputs"]["text"]
        return httpx.Response(201, json={"id": value, "status": "completed", "output": value})

    argv = ["workflow-1", str(dataset), "--case", "last", "--case", "first", "--case", "last"]
    if check_inputs:
        argv.append("--check-inputs")
    output = StringIO()
    code = await _run_cli(
        _parser().parse_args(argv), transport=httpx.MockTransport(respond), output=output
    )

    assert code == 0
    report = json.loads(output.getvalue())
    assert report["total"] == 2
    assert [case["id"] for case in report["cases"]] == ["first", "last"]
    if check_inputs:
        assert calls == [("/v1/workflows/workflow-1/validate", b"")]
    else:
        assert [(path, json.loads(body)) for path, body in calls] == [
            ("/v1/workflows/workflow-1/runs", {"inputs": {"text": "one"}}),
            ("/v1/workflows/workflow-1/runs", {"inputs": {"text": "two"}}),
        ]


async def test_cli_rejects_unknown_case_ids_before_contacting_api(tmp_path: Path) -> None:
    dataset = tmp_path / "selected.jsonl"
    dataset.write_text('{"id":"known","expected_output":null}\n', encoding="utf-8")

    def respond(request: httpx.Request) -> httpx.Response:
        pytest.fail(f"Unexpected request to {request.url.path}")

    args = _parser().parse_args(
        ["workflow-1", str(dataset), "--case", "known", "--case", "Known", "--case", "absent"]
    )
    output = StringIO()
    with pytest.raises(ValueError, match="Unknown evaluation case IDs: 'Known', 'absent'"):
        await _run_cli(args, transport=httpx.MockTransport(respond), output=output)
    assert output.getvalue() == ""


def test_cli_returns_two_for_an_invalid_dataset(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    dataset = tmp_path / "invalid.jsonl"
    dataset.write_text('{"id":"selected","expected_output":null}\nnot-json\n', encoding="utf-8")
    monkeypatch.setattr(
        sys, "argv", ["agent-evaluate", "workflow-1", str(dataset), "--case", "selected"]
    )

    with pytest.raises(SystemExit) as raised:
        main()

    assert raised.value.code == 2
    assert "Invalid evaluation case on line 2" in capsys.readouterr().err
