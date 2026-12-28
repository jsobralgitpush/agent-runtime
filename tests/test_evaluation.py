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

    args = _parser().parse_args(["workflow-1", str(dataset), "--check-inputs"])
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


def test_cli_returns_two_for_an_invalid_dataset(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    dataset = tmp_path / "invalid.jsonl"
    dataset.write_text("not-json\n", encoding="utf-8")
    monkeypatch.setattr(sys, "argv", ["agent-evaluate", "workflow-1", str(dataset)])

    with pytest.raises(SystemExit) as raised:
        main()

    assert raised.value.code == 2
    assert "Invalid evaluation case on line 1" in capsys.readouterr().err
