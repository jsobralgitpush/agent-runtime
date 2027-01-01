from datetime import UTC, datetime, timedelta

import pytest
from fastapi import HTTPException, Response
from httpx import AsyncClient
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from app.api import (
    archive_workflow,
    list_run_recovery_events,
    list_workflow_lifecycle_events,
    list_workflow_recovery_events,
    list_workflow_runs,
    list_workflows,
    restore_workflow,
    summarize_run_recovery_events,
    summarize_workflow_lifecycle_events,
    summarize_workflow_recovery_events,
    summarize_workflow_runs,
    summarize_workflows,
)
from app.config import Settings
from app.engine import WorkerLeaseLostError, assert_active_lease
from app.metrics import METRICS_CONTENT_TYPE
from app.models import (
    RunRecoveryOutcome,
    RunStatus,
    StepRun,
    Workflow,
    WorkflowLifecycleAction,
    WorkflowLifecycleEvent,
    WorkflowRun,
    WorkflowRunRecoveryEvent,
)
from app.worker import (
    LEASE_EXPIRED_ERROR,
    claim_next_run,
    recover_expired_runs,
    renew_lease,
    run_worker_once,
)
from tests.conftest import TestSession


async def create_workflow(client: AsyncClient) -> dict[str, object]:
    response = await client.post(
        "/v1/workflows",
        json={
            "name": "Writer",
            "description": "A deterministic example",
            "definition": {
                "steps": [
                    {
                        "key": "draft",
                        "type": "llm",
                        "provider": "fake",
                        "input": "Explain ${input.topic}",
                    },
                    {
                        "key": "publish",
                        "type": "tool",
                        "tool": "uppercase",
                        "input": "${steps.draft.output}",
                    },
                ]
            },
        },
    )
    assert response.status_code == 201
    return response.json()


async def create_approval_workflow(client: AsyncClient) -> dict[str, object]:
    response = await client.post(
        "/v1/workflows",
        json={
            "name": "Reviewed publisher",
            "definition": {
                "steps": [
                    {
                        "key": "prepare",
                        "type": "tool",
                        "tool": "echo",
                        "input": "${input.message}",
                    },
                    {
                        "key": "review",
                        "type": "approval",
                        "depends_on": ["prepare"],
                        "input": {
                            "candidate": "${steps.prepare.output}",
                            "operation_key": "${runtime.operation_key}",
                        },
                    },
                    {
                        "key": "publish",
                        "type": "tool",
                        "tool": "uppercase",
                        "depends_on": ["review"],
                        "input": "${steps.prepare.output}",
                    },
                ]
            },
        },
    )
    assert response.status_code == 201
    return response.json()


async def test_health(client: AsyncClient) -> None:
    response = await client.get("/v1/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


async def test_readiness_checks_database_connectivity(client: AsyncClient) -> None:
    response = await client.get("/v1/ready")

    assert response.status_code == 200
    assert response.json() == {"status": "ready"}


async def test_readiness_sanitizes_database_failures(
    client: AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def unavailable_database(
        session: AsyncSession,
        statement: object,
        *args: object,
        **kwargs: object,
    ) -> None:
        raise SQLAlchemyError("sensitive connection detail")

    monkeypatch.setattr(AsyncSession, "execute", unavailable_database)

    response = await client.get("/v1/ready")

    assert response.status_code == 503
    assert response.json() == {"detail": {"code": "database_unavailable"}}
    assert "sensitive" not in response.text


async def test_provider_discovery_lists_available_names_without_configuration(
    client: AsyncClient,
) -> None:
    response = await client.get("/v1/providers")

    assert response.status_code == 200
    providers = response.json()
    names = [provider["name"] for provider in providers]
    assert names == sorted(names)
    assert "fake" in names
    assert all(set(provider) == {"name"} for provider in providers)


async def test_tool_discovery_lists_allowlisted_names_only(client: AsyncClient) -> None:
    response = await client.get("/v1/tools")

    assert response.status_code == 200
    assert response.json() == [
        {"name": "echo"},
        {"name": "extract_field"},
        {"name": "uppercase"},
    ]


async def test_workflow_creation_rejects_unknown_extensions_before_persisting(
    client: AsyncClient,
) -> None:
    response = await client.post(
        "/v1/workflows",
        json={
            "name": "Invalid extensions",
            "definition": {
                "steps": [
                    {
                        "key": "draft",
                        "type": "llm",
                        "provider": "missing-primary",
                        "fallback_providers": ["missing-fallback"],
                    },
                    {
                        "key": "publish",
                        "type": "tool",
                        "tool": "missing-tool",
                    },
                ]
            },
        },
    )

    assert response.status_code == 422
    assert response.json() == {
        "detail": {
            "code": "unknown_workflow_extensions",
            "unknown_providers": ["missing-fallback", "missing-primary"],
            "unknown_tools": ["missing-tool"],
        }
    }
    workflows = await client.get("/v1/workflows")
    assert workflows.json() == []


async def test_workflow_validation_returns_execution_plan_without_persisting(
    client: AsyncClient,
) -> None:
    response = await client.post(
        "/v1/workflows/validate",
        json={
            "name": "Validated draft",
            "definition": {
                "max_parallel_steps": 2,
                "steps": [
                    {
                        "key": "publish",
                        "type": "tool",
                        "tool": "uppercase",
                        "depends_on": ["metadata", "audit", "review"],
                        "input": "${steps.draft.output}",
                    },
                    {
                        "key": "metadata",
                        "type": "tool",
                        "tool": "uppercase",
                        "depends_on": ["draft"],
                    },
                    {
                        "key": "audit",
                        "type": "tool",
                        "tool": "uppercase",
                        "depends_on": ["draft"],
                    },
                    {
                        "key": "review",
                        "type": "approval",
                        "depends_on": ["draft"],
                        "input": {
                            "${input.ignored_key}": [
                                "${input.language}",
                                "${input.topic}",
                                "${runtime.run_id}",
                                "${input.invalid.path}",
                                None,
                            ]
                        },
                    },
                    {"key": "draft", "type": "llm", "input": "Write about ${input.topic}"},
                ],
            },
        },
    )

    assert response.status_code == 200
    assert response.json() == {
        "valid": True,
        "execution_order": ["draft", "metadata", "audit", "review", "publish"],
        "execution_batches": [
            ["draft"],
            ["metadata", "audit"],
            ["review"],
            ["publish"],
        ],
        "output_step": "publish",
        "required_providers": ["fake"],
        "required_tools": ["uppercase"],
        "required_input_keys": ["language", "topic"],
        "unavailable_step_outputs": [],
        "unknown_runtime_references": [],
    }
    workflows = await client.get("/v1/workflows")
    assert workflows.json() == []


async def test_workflow_validation_reuses_extension_preflight(client: AsyncClient) -> None:
    response = await client.post(
        "/v1/workflows/validate",
        json={
            "name": "Invalid draft",
            "definition": {
                "steps": [
                    {"key": "draft", "type": "llm", "provider": "missing-provider"},
                    {"key": "publish", "type": "tool", "tool": "missing-tool"},
                ]
            },
        },
    )

    assert response.status_code == 422
    assert response.json() == {
        "detail": {
            "code": "unknown_workflow_extensions",
            "unknown_providers": ["missing-provider"],
            "unknown_tools": ["missing-tool"],
        }
    }
    workflows = await client.get("/v1/workflows")
    assert workflows.json() == []


async def test_workflow_validation_returns_empty_input_manifest_without_references(
    client: AsyncClient,
) -> None:
    response = await client.post(
        "/v1/workflows/validate",
        json={
            "name": "Static workflow",
            "definition": {"steps": [{"key": "draft", "type": "llm", "input": "Static text"}]},
        },
    )

    assert response.status_code == 200
    assert response.json()["required_input_keys"] == []


async def test_workflow_validation_warns_about_unavailable_step_outputs(
    client: AsyncClient,
) -> None:
    payload = {
        "name": "Output references",
        "definition": {
            "max_parallel_steps": 2,
            "steps": [
                {"key": "start", "type": "llm"},
                {
                    "key": "left",
                    "type": "tool",
                    "tool": "echo",
                    "depends_on": ["start"],
                    "input": {
                        "${steps.ignored.output}": [
                            "${steps.right.output}",
                            "Duplicate ${steps.right.output}; later ${steps.finish.output}",
                            "${steps.start.output}",
                            "${steps.left.output}",
                            "${steps.typo.output}",
                        ]
                    },
                },
                {"key": "right", "type": "llm", "depends_on": ["start"]},
                {
                    "key": "finish",
                    "type": "approval",
                    "depends_on": ["left", "right"],
                    "input": "${steps.right.output}",
                },
            ],
        },
    }
    expected = [
        {"step_key": "left", "referenced_step_key": key}
        for key in ("finish", "left", "right", "typo")
    ]

    draft = await client.post("/v1/workflows/validate", json=payload)
    assert draft.status_code == 200
    assert draft.json()["valid"] is True
    assert draft.json()["unavailable_step_outputs"] == expected
    assert (await client.get("/v1/workflows")).json() == []

    created = await client.post("/v1/workflows", json=payload)
    assert created.status_code == 201
    persisted = await client.post(f"/v1/workflows/{created.json()['id']}/validate")
    assert persisted.status_code == 200
    assert persisted.json() == draft.json()


async def test_workflow_validation_warns_about_unknown_runtime_references(
    client: AsyncClient,
) -> None:
    payload = {
        "name": "Runtime reference preflight",
        "definition": {
            "steps": [
                {
                    "key": "draft",
                    "type": "llm",
                    "input": {
                        "${runtime.ignored_key}": [
                            "${runtime.run_id}",
                            "${runtime.step_key}",
                            "${runtime.operation_key}",
                            "Private prompt ${runtime.runID} ${runtime.fake} ${runtime.runID}",
                        ]
                    },
                },
                {"key": "review", "type": "approval", "input": "${runtime.fake}"},
            ]
        },
    }
    draft = await client.post("/v1/workflows/validate", json=payload)
    assert draft.status_code == 200
    assert draft.json()["valid"] is True
    assert draft.json()["unknown_runtime_references"] == [
        {"step_key": "draft", "runtime_key": "fake"},
        {"step_key": "draft", "runtime_key": "runID"},
        {"step_key": "review", "runtime_key": "fake"},
    ]
    assert draft.json()["required_input_keys"] == []
    assert "Private prompt" not in draft.text
    assert (await client.get("/v1/workflows")).json() == []

    created = await client.post("/v1/workflows", json=payload)
    assert created.status_code == 201
    persisted = await client.post(f"/v1/workflows/{created.json()['id']}/validate")
    assert persisted.status_code == 200
    assert persisted.json() == draft.json()


async def test_persisted_workflow_validation_is_read_only_for_archived_workflows(
    client: AsyncClient,
) -> None:
    workflow = await create_workflow(client)
    archived = await client.post(f"/v1/workflows/{workflow['id']}/archive")
    assert archived.status_code == 200

    response = await client.post(f"/v1/workflows/{workflow['id']}/validate")

    assert response.status_code == 200
    assert response.json() == {
        "valid": True,
        "execution_order": ["draft", "publish"],
        "execution_batches": [["draft"], ["publish"]],
        "output_step": "publish",
        "required_providers": ["fake"],
        "required_tools": ["uppercase"],
        "required_input_keys": ["topic"],
        "unavailable_step_outputs": [],
        "unknown_runtime_references": [],
    }
    persisted = await client.get(f"/v1/workflows/{workflow['id']}")
    assert persisted.status_code == 200
    assert persisted.json()["archived_at"] == archived.json()["archived_at"]
    events = await client.get(f"/v1/workflows/{workflow['id']}/lifecycle-events")
    assert [event["action"] for event in events.json()] == ["archived"]


@pytest.mark.parametrize(
    ("inputs", "missing"),
    [
        ({}, ["allow", "locale", "topic"]),
        ({"topic": None}, ["allow", "locale"]),
        ({"topic": "not echoed", "locale": "", "allow": False, "extra": 1}, []),
    ],
)
async def test_workflow_validation_checks_proposed_run_inputs_without_execution(
    client: AsyncClient, inputs: dict[str, object], missing: list[str]
) -> None:
    payload = {
        "name": "Input preflight",
        "definition": {
            "steps": [
                {
                    "key": "draft",
                    "type": "llm",
                    "input": "${input.topic} in ${input.locale}",
                },
                {"key": "review", "type": "approval", "input": "${input.allow}"},
            ]
        },
    }
    draft = await client.post("/v1/workflows/validate", json={**payload, "inputs": inputs})
    assert draft.status_code == 200
    assert draft.json()["valid"] is True
    assert draft.json()["missing_input_keys"] == missing
    assert "not echoed" not in draft.text
    assert (await client.get("/v1/workflows")).json() == []

    created = await client.post("/v1/workflows", json=payload)
    assert created.status_code == 201
    workflow_url = f"/v1/workflows/{created.json()['id']}"
    assert (await client.post(f"{workflow_url}/archive")).status_code == 200
    persisted = await client.post(f"{workflow_url}/validate", json={"inputs": inputs})
    assert persisted.status_code == 200
    assert persisted.json() == draft.json()
    runs = await client.get(f"{workflow_url}/runs")
    assert runs.status_code == 200
    assert runs.json()["items"] == []


async def test_workflow_validation_rejects_non_object_inputs(client: AsyncClient) -> None:
    payload = {
        "name": "Input preflight",
        "definition": {"steps": [{"key": "draft", "type": "llm"}]},
    }
    draft = await client.post("/v1/workflows/validate", json={**payload, "inputs": []})
    assert draft.status_code == 422

    created = await client.post("/v1/workflows", json=payload)
    assert created.status_code == 201
    persisted = await client.post(
        f"/v1/workflows/{created.json()['id']}/validate", json={"inputs": []}
    )
    assert persisted.status_code == 422


async def test_persisted_workflow_validation_uses_current_extension_registry(
    client: AsyncClient,
) -> None:
    async with TestSession() as session:
        workflow = Workflow(
            name="Legacy workflow",
            definition={
                "steps": [
                    {"key": "draft", "type": "llm", "provider": "removed-provider"},
                    {"key": "publish", "type": "tool", "tool": "removed-tool"},
                ]
            },
        )
        session.add(workflow)
        await session.commit()
        await session.refresh(workflow)
        workflow_id = workflow.id

    response = await client.post(f"/v1/workflows/{workflow_id}/validate")

    assert response.status_code == 422
    assert response.json() == {
        "detail": {
            "code": "unknown_workflow_extensions",
            "unknown_providers": ["removed-provider"],
            "unknown_tools": ["removed-tool"],
        }
    }


async def test_persisted_workflow_validation_returns_not_found(client: AsyncClient) -> None:
    response = await client.post("/v1/workflows/missing-workflow/validate")

    assert response.status_code == 404
    assert response.json() == {"detail": "Workflow not found"}


async def test_prometheus_metrics_use_bounded_route_labels(client: AsyncClient) -> None:
    await client.get("/v1/health")
    await client.get("/v1/runs/missing-run")
    await client.get("/v1/not-a-real-route/123")
    await client.request("CUSTOM", "/v1/health")

    response = await client.get("/v1/metrics")

    assert response.status_code == 200
    assert response.headers["content-type"] == METRICS_CONTENT_TYPE
    assert (
        'agent_runtime_http_requests_total{method="GET",route="/v1/health",status_code="200"}'
        in response.text
    )
    assert (
        'agent_runtime_http_requests_total{method="GET",route="/v1/runs/{run_id}",'
        'status_code="404"}' in response.text
    )
    assert "agent_runtime_http_request_duration_seconds_bucket" in response.text
    assert "agent_runtime_http_requests_in_progress" in response.text
    assert (
        'agent_runtime_http_requests_total{method="GET",route="unmatched",status_code="404"}'
        in response.text
    )
    assert (
        'agent_runtime_http_requests_total{method="OTHER",route="/v1/health",status_code="405"}'
        in response.text
    )
    assert "missing-run" not in response.text
    assert "not-a-real-route" not in response.text
    assert 'route="/v1/metrics"' not in response.text
    assert "agent_runtime_queue_depth 0.0" in response.text
    assert "agent_runtime_queue_oldest_pending_age_seconds 0.0" in response.text


async def test_prometheus_metrics_report_database_queue_health(client: AsyncClient) -> None:
    workflow = await create_workflow(client)
    run_url = f"/v1/workflows/{workflow['id']}/runs"
    first = await client.post(run_url, json={"inputs": {}}, headers={"Prefer": "respond-async"})
    second = await client.post(run_url, json={"inputs": {}}, headers={"Prefer": "respond-async"})
    observed_at = datetime.now(UTC)

    async with TestSession() as session:
        first_run = await session.get(WorkflowRun, first.json()["id"])
        second_run = await session.get(WorkflowRun, second.json()["id"])
        assert first_run is not None
        assert second_run is not None
        first_run.created_at = observed_at - timedelta(seconds=90)
        second_run.created_at = observed_at - timedelta(seconds=20)
        await session.commit()

    metrics = (await client.get("/v1/metrics")).text
    assert "agent_runtime_queue_depth 2.0" in metrics
    age_line = next(
        line
        for line in metrics.splitlines()
        if line.startswith("agent_runtime_queue_oldest_pending_age_seconds ")
    )
    age_seconds = float(age_line.rsplit(" ", 1)[1])
    assert 90 <= age_seconds < 95


async def test_create_list_and_get_workflow(client: AsyncClient) -> None:
    created = await create_workflow(client)
    listed = await client.get("/v1/workflows")
    fetched = await client.get(f"/v1/workflows/{created['id']}")
    assert listed.status_code == 200
    assert len(listed.json()) == 1
    assert fetched.json() == created
    assert created["archived_at"] is None


async def test_archive_workflow_blocks_new_runs_but_preserves_existing_work(
    client: AsyncClient,
) -> None:
    workflow = await create_workflow(client)
    run_url = f"/v1/workflows/{workflow['id']}/runs"
    queued = await client.post(
        run_url,
        json={"inputs": {"topic": "already accepted"}},
        headers={"Prefer": "respond-async", "Idempotency-Key": "accepted-before-archive"},
    )
    assert queued.status_code == 202

    archived = await client.post(f"/v1/workflows/{workflow['id']}/archive")
    repeated = await client.post(f"/v1/workflows/{workflow['id']}/archive")

    assert archived.status_code == 200
    assert archived.json()["archived_at"] is not None
    assert repeated.status_code == 200
    assert repeated.json()["archived_at"] == archived.json()["archived_at"]
    assert (await client.get(f"/v1/workflows/{workflow['id']}")).json() == archived.json()
    events = await client.get(f"/v1/workflows/{workflow['id']}/lifecycle-events")
    assert [event["action"] for event in events.json()] == ["archived"]
    assert events.json()[0]["created_at"] == archived.json()["archived_at"]

    rejected = await client.post(run_url, json={"inputs": {"topic": "new work"}})
    replayed = await client.post(
        run_url,
        json={"inputs": {"topic": "changed by retry"}},
        headers={"Idempotency-Key": "accepted-before-archive"},
    )

    assert rejected.status_code == 409
    assert rejected.json() == {"detail": {"code": "workflow_archived"}}
    assert replayed.status_code == 201
    assert replayed.json()["id"] == queued.json()["id"]
    assert replayed.json()["inputs"] == {"topic": "already accepted"}

    assert await run_worker_once(TestSession, Settings(app_env="test")) is True
    completed = await client.get(f"/v1/runs/{queued.json()['id']}")
    assert completed.json()["status"] == RunStatus.completed


async def test_archive_workflow_rejects_missing_workflow(client: AsyncClient) -> None:
    response = await client.post("/v1/workflows/not-found/archive")

    assert response.status_code == 404
    assert response.json() == {"detail": "Workflow not found"}


async def test_workflow_lifecycle_events_record_optional_reasons(client: AsyncClient) -> None:
    workflow = await create_workflow(client)
    archive_url = f"/v1/workflows/{workflow['id']}/archive"
    restore_url = f"/v1/workflows/{workflow['id']}/restore"

    archived = await client.post(archive_url, json={"reason": "Replaced by the v2 workflow"})
    repeated_archive = await client.post(archive_url, json={"reason": "Ignored no-op reason"})
    restored = await client.post(restore_url, json={"reason": "Rollback required"})

    assert archived.status_code == 200
    assert repeated_archive.status_code == 200
    assert restored.status_code == 200
    events = await client.get(f"/v1/workflows/{workflow['id']}/lifecycle-events")
    assert [(event["action"], event["reason"]) for event in events.json()] == [
        ("archived", "Replaced by the v2 workflow"),
        ("restored", "Rollback required"),
    ]


async def test_workflow_lifecycle_reason_validation(client: AsyncClient) -> None:
    workflow = await create_workflow(client)
    archive_url = f"/v1/workflows/{workflow['id']}/archive"

    empty = await client.post(archive_url, json={"reason": ""})
    too_long = await client.post(archive_url, json={"reason": "x" * 1001})

    assert empty.status_code == 422
    assert too_long.status_code == 422
    assert (await client.get(f"/v1/workflows/{workflow['id']}")).json()["archived_at"] is None
    events = await client.get(f"/v1/workflows/{workflow['id']}/lifecycle-events")
    assert events.json() == []


async def test_workflow_lifecycle_events_filter_by_reason_presence(
    client: AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workflow = await create_workflow(client)
    archive_url = f"/v1/workflows/{workflow['id']}/archive"
    restore_url = f"/v1/workflows/{workflow['id']}/restore"
    lifecycle_url = f"/v1/workflows/{workflow['id']}/lifecycle-events"

    await client.post(archive_url, json={"reason": "First retirement"})
    await client.post(restore_url)
    await client.post(archive_url)
    await client.post(restore_url, json={"reason": "Incident rollback"})
    await client.post(archive_url, json={"reason": "Final retirement"})
    await client.post(restore_url)

    first = await client.get(
        lifecycle_url,
        params={"has_reason": "true", "action": "archived", "order": "desc", "limit": 1},
    )
    second = await client.get(
        lifecycle_url,
        params={
            "has_reason": "true",
            "action": "archived",
            "order": "desc",
            "limit": 1,
            "cursor": first.headers["X-Next-Cursor"],
        },
    )
    without_reason = await client.get(lifecycle_url, params={"has_reason": "false"})
    with_reason_summary = await client.get(
        f"{lifecycle_url}/summary", params={"has_reason": "true"}
    )
    without_reason_summary = await client.get(
        f"{lifecycle_url}/summary", params={"has_reason": "false"}
    )
    invalid = await client.get(lifecycle_url, params={"has_reason": "sometimes"})

    assert [event["reason"] for event in first.json() + second.json()] == [
        "Final retirement",
        "First retirement",
    ]
    assert "X-Next-Cursor" not in second.headers
    assert [event["reason"] for event in without_reason.json()] == [None, None, None]
    assert with_reason_summary.json() == {
        "workflow_id": workflow["id"],
        "total": 3,
        "counts": {"archived": 2, "restored": 1},
    }
    assert without_reason_summary.json() == {
        "workflow_id": workflow["id"],
        "total": 3,
        "counts": {"archived": 1, "restored": 2},
    }
    assert invalid.status_code == 422

    now = datetime.now(UTC)
    created_from = now - timedelta(days=1)
    created_before = now + timedelta(days=1)
    async with TestSession() as session:
        direct_with_reason = await list_workflow_lifecycle_events(
            workflow["id"],
            session,
            Response(),
            action=WorkflowLifecycleAction.archived,
            has_reason=True,
            created_from=created_from,
            created_before=created_before,
            order="desc",
            limit=1,
        )
        direct_next_reason = await list_workflow_lifecycle_events(
            workflow["id"],
            session,
            Response(),
            action=WorkflowLifecycleAction.archived,
            has_reason=True,
            created_from=created_from,
            created_before=created_before,
            order="desc",
            limit=1,
            cursor=direct_with_reason[0].id,
        )
        direct_with_reason_summary = await summarize_workflow_lifecycle_events(
            workflow["id"],
            session,
            created_from=created_from,
            created_before=created_before,
            has_reason=True,
        )

        monkeypatch.setattr(session.get_bind().dialect, "name", "postgresql")
        direct_without_reason = await list_workflow_lifecycle_events(
            workflow["id"],
            session,
            Response(),
            has_reason=False,
            created_from=created_from,
            created_before=created_before,
        )
        direct_without_reason_summary = await summarize_workflow_lifecycle_events(
            workflow["id"],
            session,
            created_from=created_from,
            created_before=created_before,
            has_reason=False,
        )

    assert [event.reason for event in direct_with_reason + direct_next_reason] == [
        "Final retirement",
        "First retirement",
    ]
    assert len(direct_without_reason) == 3
    assert direct_with_reason_summary.total == 3
    assert direct_without_reason_summary.total == 3


async def test_workflow_lifecycle_events_search_reasons(client: AsyncClient) -> None:
    workflow = await create_workflow(client)
    archive_url = f"/v1/workflows/{workflow['id']}/archive"
    restore_url = f"/v1/workflows/{workflow['id']}/restore"
    lifecycle_url = f"/v1/workflows/{workflow['id']}/lifecycle-events"

    await client.post(archive_url, json={"reason": "Replaced by V2"})
    await client.post(restore_url, json={"reason": "Rollback after provider incident"})
    await client.post(archive_url, json={"reason": "V2 permanently retired"})
    await client.post(restore_url)
    await client.post(archive_url, json={"reason": "Exceeded 50% cost"})
    await client.post(restore_url, json={"reason": "Runbook_v3"})

    first = await client.get(
        lifecycle_url,
        params={"reason_contains": "v2", "action": "archived", "order": "desc", "limit": 1},
    )
    second = await client.get(
        lifecycle_url,
        params={
            "reason_contains": "V2",
            "action": "archived",
            "order": "desc",
            "limit": 1,
            "cursor": first.headers["X-Next-Cursor"],
        },
    )
    literal_wildcard = await client.get(lifecycle_url, params={"reason_contains": "50%"})
    literal_underscore = await client.get(lifecycle_url, params={"reason_contains": "book_v"})
    impossible_presence = await client.get(
        lifecycle_url,
        params={"reason_contains": "v2", "has_reason": "false"},
    )
    summary = await client.get(
        f"{lifecycle_url}/summary",
        params={"reason_contains": "PROVIDER"},
    )
    invalid = await client.get(lifecycle_url, params={"reason_contains": ""})

    assert [event["reason"] for event in first.json() + second.json()] == [
        "V2 permanently retired",
        "Replaced by V2",
    ]
    assert "X-Next-Cursor" not in second.headers
    assert [event["reason"] for event in literal_wildcard.json()] == ["Exceeded 50% cost"]
    assert [event["reason"] for event in literal_underscore.json()] == ["Runbook_v3"]
    assert impossible_presence.json() == []
    assert summary.json() == {
        "workflow_id": workflow["id"],
        "total": 1,
        "counts": {"archived": 0, "restored": 1},
    }
    assert invalid.status_code == 422

    async with TestSession() as session:
        direct_events = await list_workflow_lifecycle_events(
            workflow["id"], session, Response(), reason_contains="v2"
        )
        direct_summary = await summarize_workflow_lifecycle_events(
            workflow["id"], session, reason_contains="provider"
        )

    assert len(direct_events) == 2
    assert direct_summary.total == 1


async def test_restore_workflow_reactivates_definition_and_preserves_history(
    client: AsyncClient,
) -> None:
    workflow = await create_workflow(client)
    run_url = f"/v1/workflows/{workflow['id']}/runs"
    first_run = await client.post(run_url, json={"inputs": {"topic": "before restore"}})
    assert first_run.status_code == 201

    archived = await client.post(f"/v1/workflows/{workflow['id']}/archive")
    rejected = await client.post(run_url, json={"inputs": {"topic": "while archived"}})
    restored = await client.post(f"/v1/workflows/{workflow['id']}/restore")
    repeated = await client.post(f"/v1/workflows/{workflow['id']}/restore")
    second_run = await client.post(run_url, json={"inputs": {"topic": "after restore"}})

    assert archived.json()["archived_at"] is not None
    assert rejected.status_code == 409
    assert restored.status_code == 200
    assert restored.json() == workflow
    assert repeated.json() == workflow
    assert second_run.status_code == 201
    assert second_run.json()["status"] == RunStatus.completed
    events = await client.get(f"/v1/workflows/{workflow['id']}/lifecycle-events")
    assert [event["action"] for event in events.json()] == ["archived", "restored"]

    history = await client.get(run_url)
    assert {run["id"] for run in history.json()["items"]} == {
        first_run.json()["id"],
        second_run.json()["id"],
    }
    assert (await client.get("/v1/workflows", params={"archived": "true"})).json() == []
    assert (await client.get("/v1/workflows", params={"archived": "false"})).json() == [workflow]


async def test_restore_workflow_revalidates_extensions(client: AsyncClient) -> None:
    archived_at = datetime.now(UTC)
    async with TestSession() as session:
        workflow = Workflow(
            name="Unavailable provider",
            definition={"steps": [{"key": "draft", "type": "llm", "provider": "missing-provider"}]},
            archived_at=archived_at,
        )
        session.add(workflow)
        await session.commit()
        await session.refresh(workflow)
        workflow_id = workflow.id

    response = await client.post(f"/v1/workflows/{workflow_id}/restore")
    events = await client.get(f"/v1/workflows/{workflow_id}/lifecycle-events")

    assert response.status_code == 422
    assert response.json() == {
        "detail": {
            "code": "unknown_workflow_extensions",
            "unknown_providers": ["missing-provider"],
            "unknown_tools": [],
        }
    }
    fetched = await client.get(f"/v1/workflows/{workflow_id}")
    assert fetched.json()["archived_at"] is not None
    assert events.status_code == 200
    assert events.json() == []


async def test_restore_workflow_rejects_missing_workflow(client: AsyncClient) -> None:
    response = await client.post("/v1/workflows/not-found/restore")

    assert response.status_code == 404
    assert response.json() == {"detail": "Workflow not found"}


async def test_workflow_lifecycle_event_transaction_is_idempotent() -> None:
    async with TestSession() as session:
        workflow = Workflow(
            name="Audited lifecycle",
            definition={"steps": [{"key": "draft", "type": "llm"}]},
        )
        session.add(workflow)
        await session.commit()
        await session.refresh(workflow)

        archived = await archive_workflow(workflow.id, session)
        repeated_archive = await archive_workflow(workflow.id, session)
        restored = await restore_workflow(workflow.id, session)
        repeated = await restore_workflow(workflow.id, session)
        events = await list_workflow_lifecycle_events(
            workflow.id,
            session,
            Response(),
            action=None,
            limit=None,
            cursor=None,
        )

        assert archived is repeated_archive
        assert restored.archived_at is None
        assert repeated is restored
        assert [event.action for event in events] == [
            WorkflowLifecycleAction.archived,
            WorkflowLifecycleAction.restored,
        ]
        first_response = Response()
        first_page = await list_workflow_lifecycle_events(
            workflow.id,
            session,
            first_response,
            action=None,
            limit=1,
            cursor=None,
        )
        second_response = Response()
        second_page = await list_workflow_lifecycle_events(
            workflow.id,
            session,
            second_response,
            action=None,
            limit=1,
            cursor=first_response.headers["X-Next-Cursor"],
        )
        assert first_page + second_page == events
        assert "X-Next-Cursor" not in second_response.headers
        archived_events = await list_workflow_lifecycle_events(
            workflow.id,
            session,
            Response(),
            action=WorkflowLifecycleAction.archived,
            limit=None,
            cursor=None,
        )
        assert [event.action for event in archived_events] == [WorkflowLifecycleAction.archived]
        summary = await summarize_workflow_lifecycle_events(
            workflow.id,
            session,
            created_from=None,
            created_before=None,
        )
        assert summary.model_dump(mode="json") == {
            "workflow_id": workflow.id,
            "total": 2,
            "counts": {"archived": 1, "restored": 1},
        }
        persisted = await session.get(Workflow, workflow.id)
        assert persisted is not None
        assert persisted.archived_at is None
        with pytest.raises(HTTPException, match="Workflow not found") as error:
            await restore_workflow("not-found", session)
        assert error.value.status_code == 404
        with pytest.raises(HTTPException, match="Workflow not found") as event_error:
            await list_workflow_lifecycle_events(
                "not-found",
                session,
                Response(),
                action=None,
                limit=None,
                cursor=None,
            )
        assert event_error.value.status_code == 404


async def test_workflow_lifecycle_events_reject_missing_workflow(client: AsyncClient) -> None:
    response = await client.get("/v1/workflows/not-found/lifecycle-events")

    assert response.status_code == 404
    assert response.json() == {"detail": "Workflow not found"}


async def test_workflow_lifecycle_events_support_opt_in_cursor_pagination(
    client: AsyncClient,
) -> None:
    workflow = await create_workflow(client)
    lifecycle_url = f"/v1/workflows/{workflow['id']}/lifecycle-events"
    for _ in range(2):
        assert (await client.post(f"/v1/workflows/{workflow['id']}/archive")).status_code == 200
        assert (await client.post(f"/v1/workflows/{workflow['id']}/restore")).status_code == 200

    async with TestSession() as session:
        events = list(
            await session.scalars(
                select(WorkflowLifecycleEvent).where(
                    WorkflowLifecycleEvent.workflow_id == workflow["id"]
                )
            )
        )
        shared_timestamp = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
        for event in events:
            event.created_at = shared_timestamp
        await session.commit()

    unbounded = await client.get(lifecycle_url)
    first = await client.get(lifecycle_url, params={"limit": 2})
    cursor = first.headers["X-Next-Cursor"]
    second = await client.get(lifecycle_url, params={"limit": 2, "cursor": cursor})

    assert first.status_code == 200
    assert second.status_code == 200
    assert "X-Next-Cursor" not in unbounded.headers
    assert "X-Next-Cursor" not in second.headers
    assert first.json() + second.json() == unbounded.json()
    assert len({event["id"] for event in first.json() + second.json()}) == 4


async def test_workflow_lifecycle_event_pagination_rejects_invalid_cursors(
    client: AsyncClient,
) -> None:
    workflow = await create_workflow(client)
    other_workflow = await create_workflow(client)
    lifecycle_url = f"/v1/workflows/{workflow['id']}/lifecycle-events"
    await client.post(f"/v1/workflows/{other_workflow['id']}/archive")
    other_events = await client.get(f"/v1/workflows/{other_workflow['id']}/lifecycle-events")
    other_cursor = other_events.json()[0]["id"]

    missing_limit = await client.get(lifecycle_url, params={"cursor": "unknown"})
    unknown = await client.get(lifecycle_url, params={"limit": 10, "cursor": "unknown"})
    wrong_workflow = await client.get(
        lifecycle_url,
        params={"limit": 10, "cursor": other_cursor},
    )

    assert missing_limit.status_code == 422
    assert missing_limit.json() == {
        "detail": {"code": "workflow_lifecycle_event_pagination_limit_required"}
    }
    assert unknown.status_code == 422
    assert unknown.json() == {"detail": {"code": "invalid_workflow_lifecycle_event_cursor"}}
    assert wrong_workflow.status_code == 422
    assert wrong_workflow.json() == unknown.json()


async def test_workflow_lifecycle_events_filter_by_action_and_paginate(
    client: AsyncClient,
) -> None:
    workflow = await create_workflow(client)
    lifecycle_url = f"/v1/workflows/{workflow['id']}/lifecycle-events"
    for _ in range(3):
        await client.post(f"/v1/workflows/{workflow['id']}/archive")
        await client.post(f"/v1/workflows/{workflow['id']}/restore")

    archived = await client.get(lifecycle_url, params={"action": "archived"})
    restored = await client.get(lifecycle_url, params={"action": "restored"})
    first = await client.get(lifecycle_url, params={"action": "archived", "limit": 2})
    second = await client.get(
        lifecycle_url,
        params={
            "action": "archived",
            "limit": 2,
            "cursor": first.headers["X-Next-Cursor"],
        },
    )
    invalid = await client.get(lifecycle_url, params={"action": "deleted"})

    assert [event["action"] for event in archived.json()] == ["archived"] * 3
    assert [event["action"] for event in restored.json()] == ["restored"] * 3
    assert first.json() + second.json() == archived.json()
    assert "X-Next-Cursor" not in second.headers
    assert invalid.status_code == 422


async def test_workflow_lifecycle_events_filter_by_creation_time_and_paginate(
    client: AsyncClient,
) -> None:
    workflow = await create_workflow(client)
    lifecycle_url = f"/v1/workflows/{workflow['id']}/lifecycle-events"
    for _ in range(3):
        await client.post(f"/v1/workflows/{workflow['id']}/archive")
        await client.post(f"/v1/workflows/{workflow['id']}/restore")

    base_time = datetime(2026, 1, 2, tzinfo=UTC)
    async with TestSession() as session:
        events = list(
            await session.scalars(
                select(WorkflowLifecycleEvent)
                .where(WorkflowLifecycleEvent.workflow_id == workflow["id"])
                .order_by(WorkflowLifecycleEvent.created_at, WorkflowLifecycleEvent.id)
            )
        )
        for offset, event in enumerate(events):
            event.created_at = base_time + timedelta(minutes=offset)
        await session.commit()

    bounds = {
        "created_from": "2026-01-02T01:01:00+01:00",
        "created_before": "2026-01-02T00:05:00Z",
    }
    bounded = await client.get(lifecycle_url, params=bounds)
    first = await client.get(
        lifecycle_url,
        params={**bounds, "action": "archived", "limit": 1},
    )
    second = await client.get(
        lifecycle_url,
        params={
            **bounds,
            "action": "archived",
            "limit": 1,
            "cursor": first.headers["X-Next-Cursor"],
        },
    )

    assert [event["action"] for event in bounded.json()] == [
        "restored",
        "archived",
        "restored",
        "archived",
    ]
    assert first.json() + second.json() == [
        event for event in bounded.json() if event["action"] == "archived"
    ]
    assert "X-Next-Cursor" not in second.headers


async def test_workflow_lifecycle_event_time_filter_rejects_invalid_ranges(
    client: AsyncClient,
) -> None:
    workflow = await create_workflow(client)
    lifecycle_url = f"/v1/workflows/{workflow['id']}/lifecycle-events"
    reversed_range = await client.get(
        lifecycle_url,
        params={
            "created_from": "2026-01-02T00:05:00Z",
            "created_before": "2026-01-02T00:01:00Z",
        },
    )
    naive_bound = await client.get(
        lifecycle_url,
        params={"created_from": "2026-01-02T00:01:00"},
    )

    assert reversed_range.status_code == 422
    assert reversed_range.json() == {
        "detail": {
            "code": "invalid_workflow_lifecycle_event_time_range",
            "reason": "created_from_must_precede_created_before",
        }
    }
    assert naive_bound.status_code == 422
    assert naive_bound.json() == {
        "detail": {
            "code": "invalid_workflow_lifecycle_event_time_range",
            "reason": "timezone_required",
            "field": "created_from",
        }
    }


async def test_workflow_lifecycle_events_in_descending_order(
    client: AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workflow = await create_workflow(client)
    foreign_workflow = await create_workflow(client)
    base_time = datetime(2026, 12, 10, tzinfo=UTC)

    events = [
        WorkflowLifecycleEvent(
            id="00000000-0000-0000-0000-000000000051",
            workflow_id=workflow["id"],
            action=WorkflowLifecycleAction.archived,
            created_at=base_time,
        ),
        WorkflowLifecycleEvent(
            id="00000000-0000-0000-0000-000000000052",
            workflow_id=workflow["id"],
            action=WorkflowLifecycleAction.archived,
            created_at=base_time,
        ),
        WorkflowLifecycleEvent(
            id="00000000-0000-0000-0000-000000000053",
            workflow_id=workflow["id"],
            action=WorkflowLifecycleAction.restored,
            created_at=base_time + timedelta(minutes=1),
        ),
        WorkflowLifecycleEvent(
            id="00000000-0000-0000-0000-000000000054",
            workflow_id=workflow["id"],
            action=WorkflowLifecycleAction.archived,
            created_at=base_time + timedelta(minutes=2),
        ),
        WorkflowLifecycleEvent(
            id="00000000-0000-0000-0000-000000000055",
            workflow_id=workflow["id"],
            action=WorkflowLifecycleAction.archived,
            created_at=base_time + timedelta(minutes=3),
        ),
        WorkflowLifecycleEvent(
            id="00000000-0000-0000-0000-000000000050",
            workflow_id=foreign_workflow["id"],
            action=WorkflowLifecycleAction.archived,
            created_at=base_time + timedelta(minutes=4),
        ),
    ]
    async with TestSession() as session:
        session.add_all(events)
        await session.commit()

    url = f"/v1/workflows/{workflow['id']}/lifecycle-events"
    params = {
        "action": "archived",
        "created_from": "2026-12-10T00:00:00Z",
        "created_before": "2026-12-10T00:04:00Z",
        "order": "desc",
        "limit": 2,
    }
    first_page = await client.get(url, params=params)
    cursor = first_page.headers.get("X-Next-Cursor")
    second_page = await client.get(url, params={**params, "cursor": cursor})
    invalid_order = await client.get(url, params={"order": "newest"})

    assert [event["id"] for event in first_page.json()] == [
        "00000000-0000-0000-0000-000000000055",
        "00000000-0000-0000-0000-000000000054",
    ]
    assert cursor == "00000000-0000-0000-0000-000000000054"
    assert [event["id"] for event in second_page.json()] == [
        "00000000-0000-0000-0000-000000000052",
        "00000000-0000-0000-0000-000000000051",
    ]
    assert "X-Next-Cursor" not in second_page.headers
    assert invalid_order.status_code == 422

    async with TestSession() as session:
        monkeypatch.setattr(session.get_bind().dialect, "name", "postgresql")
        native_page = await list_workflow_lifecycle_events(
            workflow["id"],
            session,
            Response(),
            action=WorkflowLifecycleAction.archived,
            order="desc",
            limit=1,
            cursor="00000000-0000-0000-0000-000000000052",
        )

    assert [event.id for event in native_page] == ["00000000-0000-0000-0000-000000000051"]


async def test_workflow_lifecycle_event_summary_counts_time_bounded_actions(
    client: AsyncClient,
) -> None:
    workflow = await create_workflow(client)
    lifecycle_url = f"/v1/workflows/{workflow['id']}/lifecycle-events"
    summary_url = f"{lifecycle_url}/summary"
    for _ in range(3):
        await client.post(f"/v1/workflows/{workflow['id']}/archive")
        await client.post(f"/v1/workflows/{workflow['id']}/restore")

    base_time = datetime(2026, 1, 2, tzinfo=UTC)
    async with TestSession() as session:
        events = list(
            await session.scalars(
                select(WorkflowLifecycleEvent)
                .where(WorkflowLifecycleEvent.workflow_id == workflow["id"])
                .order_by(WorkflowLifecycleEvent.created_at, WorkflowLifecycleEvent.id)
            )
        )
        for offset, event in enumerate(events):
            event.created_at = base_time + timedelta(minutes=offset)
        await session.commit()

    unbounded = await client.get(summary_url)
    bounded = await client.get(
        summary_url,
        params={
            "created_from": "2026-01-02T00:01:00Z",
            "created_before": "2026-01-02T00:05:00Z",
        },
    )
    empty = await client.get(
        summary_url,
        params={"created_from": "2026-01-02T00:10:00Z"},
    )
    missing = await client.get("/v1/workflows/not-found/lifecycle-events/summary")
    invalid = await client.get(
        summary_url,
        params={
            "created_from": "2026-01-02T00:05:00Z",
            "created_before": "2026-01-02T00:01:00Z",
        },
    )

    assert unbounded.json() == {
        "workflow_id": workflow["id"],
        "total": 6,
        "counts": {"archived": 3, "restored": 3},
    }
    assert bounded.json() == {
        "workflow_id": workflow["id"],
        "total": 4,
        "counts": {"archived": 2, "restored": 2},
    }
    assert empty.json() == {
        "workflow_id": workflow["id"],
        "total": 0,
        "counts": {"archived": 0, "restored": 0},
    }
    assert missing.status_code == 404
    assert missing.json() == {"detail": "Workflow not found"}
    assert invalid.status_code == 422
    assert invalid.json()["detail"]["code"] == "invalid_workflow_lifecycle_event_time_range"


async def test_workflow_creation_idempotency_returns_original(client: AsyncClient) -> None:
    payload = {
        "name": "Reliable writer",
        "description": "Created exactly once",
        "definition": {"steps": [{"key": "draft", "type": "llm"}]},
    }
    headers = {"Idempotency-Key": "workflow-request-123"}

    first = await client.post("/v1/workflows", json=payload, headers=headers)
    second = await client.post("/v1/workflows", json=payload, headers=headers)

    assert first.status_code == 201
    assert second.status_code == 201
    assert second.json() == first.json()
    assert len((await client.get("/v1/workflows")).json()) == 1
    async with TestSession() as session:
        persisted = await session.get(Workflow, first.json()["id"])
        assert persisted is not None
        assert persisted.idempotency_key == "workflow-request-123"


async def test_workflow_creation_rejects_idempotency_key_reuse(client: AsyncClient) -> None:
    headers = {"Idempotency-Key": "workflow-request-456"}
    first = await client.post(
        "/v1/workflows",
        json={
            "name": "Original",
            "definition": {"steps": [{"key": "draft", "type": "llm"}]},
        },
        headers=headers,
    )
    conflict = await client.post(
        "/v1/workflows",
        json={
            "name": "Changed",
            "definition": {"steps": [{"key": "draft", "type": "llm"}]},
        },
        headers=headers,
    )

    assert first.status_code == 201
    assert conflict.status_code == 409
    assert conflict.json() == {"detail": {"code": "idempotency_key_reused"}}
    assert [workflow["id"] for workflow in (await client.get("/v1/workflows")).json()] == [
        first.json()["id"]
    ]


async def test_workflow_creation_idempotency_key_is_database_unique() -> None:
    definition = {"steps": [{"key": "draft", "type": "llm"}]}
    async with TestSession() as session:
        session.add(Workflow(name="First", idempotency_key="database-key", definition=definition))
        await session.commit()
        session.add(Workflow(name="Second", idempotency_key="database-key", definition=definition))
        with pytest.raises(IntegrityError):
            await session.commit()


async def test_workflow_creation_rejects_invalid_idempotency_key(client: AsyncClient) -> None:
    payload = {
        "name": "Invalid key",
        "definition": {"steps": [{"key": "draft", "type": "llm"}]},
    }

    empty = await client.post("/v1/workflows", json=payload, headers={"Idempotency-Key": ""})
    oversized = await client.post(
        "/v1/workflows", json=payload, headers={"Idempotency-Key": "x" * 256}
    )

    assert empty.status_code == 422
    assert oversized.status_code == 422


async def test_list_workflows_filters_by_exact_name(client: AsyncClient) -> None:
    created: list[dict[str, object]] = []
    for name in ("Writer", "Writer", "writer", "Researcher"):
        response = await client.post(
            "/v1/workflows",
            json={
                "name": name,
                "definition": {"steps": [{"key": "draft", "type": "llm"}]},
            },
        )
        assert response.status_code == 201
        created.append(response.json())

    response = await client.get("/v1/workflows", params={"name": "Writer"})

    assert response.status_code == 200
    assert {workflow["id"] for workflow in response.json()} == {
        created[0]["id"],
        created[1]["id"],
    }
    assert {workflow["name"] for workflow in response.json()} == {"Writer"}
    assert (await client.get("/v1/workflows", params={"name": "writer"})).json() == [created[2]]
    assert (await client.get("/v1/workflows", params={"name": "Missing"})).json() == []


async def test_workflow_catalog_searches_names(client: AsyncClient) -> None:
    created: dict[str, dict[str, object]] = {}
    for name in ("Reliable Writer", "Writer Helper", "Reader 50%", "Reader_v2", "Other"):
        response = await client.post(
            "/v1/workflows",
            json={
                "name": name,
                "definition": {"steps": [{"key": "draft", "type": "llm"}]},
            },
        )
        assert response.status_code == 201
        created[name] = response.json()

    archived = await client.post(f"/v1/workflows/{created['Writer Helper']['id']}/archive")
    assert archived.status_code == 200

    writers = await client.get("/v1/workflows", params={"name_contains": "WRITER"})
    first = await client.get("/v1/workflows", params={"name_contains": "writer", "limit": 1})
    second = await client.get(
        "/v1/workflows",
        params={
            "name_contains": "writer",
            "limit": 1,
            "cursor": first.headers["X-Next-Cursor"],
        },
    )
    archived_writers = await client.get(
        "/v1/workflows",
        params={"name_contains": "writer", "archived": "true"},
    )
    literal_percent = await client.get("/v1/workflows", params={"name_contains": "50%"})
    literal_underscore = await client.get("/v1/workflows", params={"name_contains": "Reader_"})
    exact_conflict = await client.get(
        "/v1/workflows",
        params={"name": "Reliable Writer", "name_contains": "helper"},
    )
    summary = await client.get("/v1/workflows/summary", params={"name_contains": "writer"})
    invalid = await client.get("/v1/workflows", params={"name_contains": ""})
    oversized = await client.get("/v1/workflows", params={"name_contains": "x" * 121})

    assert {workflow["name"] for workflow in writers.json()} == {
        "Reliable Writer",
        "Writer Helper",
    }
    assert first.json() + second.json() == writers.json()
    assert "X-Next-Cursor" not in second.headers
    assert archived_writers.json() == [archived.json()]
    assert [workflow["name"] for workflow in literal_percent.json()] == ["Reader 50%"]
    assert [workflow["name"] for workflow in literal_underscore.json()] == ["Reader_v2"]
    assert exact_conflict.json() == []
    assert summary.json() == {"total": 2, "counts": {"active": 1, "archived": 1}}
    assert invalid.status_code == 422
    assert oversized.status_code == 422

    async with TestSession() as session:
        direct = await list_workflows(session, Response(), name_contains="writer")
        direct_summary = await summarize_workflows(session, name_contains="writer")

    assert len(direct) == 2
    assert direct_summary.total == 2


async def test_workflow_catalog_searches_descriptions(client: AsyncClient) -> None:
    descriptions = (
        "Handles PAYROLL at 50% scale",
        "Migrates payroll records",
        "Literal_value path",
        None,
        "Other context",
    )
    created: list[dict[str, object]] = []
    for description in descriptions:
        payload: dict[str, object] = {
            "name": "Description search",
            "definition": {"steps": [{"key": "draft", "type": "llm"}]},
        }
        if description is not None:
            payload["description"] = description
        response = await client.post("/v1/workflows", json=payload)
        assert response.status_code == 201
        created.append(response.json())

    archived = await client.post(f"/v1/workflows/{created[1]['id']}/archive")
    assert archived.status_code == 200

    base_time = datetime(2026, 1, 3, tzinfo=UTC)
    async with TestSession() as session:
        for index, workflow_data in enumerate(created):
            workflow = await session.get(Workflow, workflow_data["id"])
            assert workflow is not None
            workflow.created_at = base_time + timedelta(minutes=index)
        await session.commit()

    first = await client.get(
        "/v1/workflows",
        params={
            "name": "Description search",
            "description_contains": "PAYROLL",
            "order": "asc",
            "limit": 1,
        },
    )
    second = await client.get(
        "/v1/workflows",
        params={
            "name": "Description search",
            "description_contains": "payroll",
            "order": "asc",
            "limit": 1,
            "cursor": first.headers["X-Next-Cursor"],
        },
    )
    archived_matches = await client.get(
        "/v1/workflows",
        params={
            "name": "Description search",
            "description_contains": "payroll",
            "archived": "true",
        },
    )
    literal_percent = await client.get(
        "/v1/workflows",
        params={"name": "Description search", "description_contains": "50%"},
    )
    literal_underscore = await client.get(
        "/v1/workflows",
        params={"name": "Description search", "description_contains": "Literal_"},
    )
    contradictory = await client.get(
        "/v1/workflows",
        params={
            "name": "Description search",
            "description_contains": "payroll",
            "has_description": "false",
        },
    )
    summary = await client.get(
        "/v1/workflows/summary",
        params={"name": "Description search", "description_contains": "payroll"},
    )
    invalid = await client.get("/v1/workflows", params={"description_contains": ""})
    oversized = await client.get("/v1/workflows", params={"description_contains": "x" * 1001})

    assert first.status_code == 200
    assert [workflow["id"] for workflow in first.json()] == [created[0]["id"]]
    assert first.headers["X-Next-Cursor"] == created[0]["id"]
    assert second.status_code == 200
    assert [workflow["id"] for workflow in second.json()] == [created[1]["id"]]
    assert "X-Next-Cursor" not in second.headers
    assert [workflow["id"] for workflow in archived_matches.json()] == [archived.json()["id"]]
    assert [workflow["id"] for workflow in literal_percent.json()] == [created[0]["id"]]
    assert [workflow["id"] for workflow in literal_underscore.json()] == [created[2]["id"]]
    assert contradictory.json() == []
    assert summary.json() == {"total": 2, "counts": {"active": 1, "archived": 1}}
    assert invalid.status_code == 422
    assert oversized.status_code == 422

    async with TestSession() as session:
        direct = await list_workflows(
            session,
            Response(),
            name="Description search",
            description_contains="payroll",
            order="asc",
        )
        direct_summary = await summarize_workflows(
            session,
            name="Description search",
            description_contains="payroll",
        )

    assert [workflow.id for workflow in direct] == [created[0]["id"], created[1]["id"]]
    assert direct_summary.total == 2


async def test_workflow_catalog_filters_description_presence(client: AsyncClient) -> None:
    created: list[dict[str, object]] = []
    for description in ("Operational notes", None, "Retired notes", None):
        payload: dict[str, object] = {
            "name": "Description coverage",
            "definition": {"steps": [{"key": "draft", "type": "llm"}]},
        }
        if description is not None:
            payload["description"] = description
        response = await client.post("/v1/workflows", json=payload)
        assert response.status_code == 201
        created.append(response.json())

    for workflow in created[2:]:
        archived = await client.post(f"/v1/workflows/{workflow['id']}/archive")
        assert archived.status_code == 200

    base_time = datetime(2026, 1, 2, tzinfo=UTC)
    async with TestSession() as session:
        for index, workflow_data in enumerate(created):
            workflow = await session.get(Workflow, workflow_data["id"])
            assert workflow is not None
            workflow.created_at = base_time + timedelta(minutes=index)
        await session.commit()

    first = await client.get(
        "/v1/workflows",
        params={
            "name": "Description coverage",
            "has_description": "true",
            "order": "asc",
            "limit": 1,
        },
    )
    second = await client.get(
        "/v1/workflows",
        params={
            "name": "Description coverage",
            "has_description": "true",
            "order": "asc",
            "limit": 1,
            "cursor": first.headers["X-Next-Cursor"],
        },
    )
    active_without_description = await client.get(
        "/v1/workflows",
        params={
            "name": "Description coverage",
            "has_description": "false",
            "archived": "false",
        },
    )
    described_summary = await client.get(
        "/v1/workflows/summary",
        params={"name": "Description coverage", "has_description": "true"},
    )
    undescribed_summary = await client.get(
        "/v1/workflows/summary",
        params={"name": "Description coverage", "has_description": "false"},
    )
    invalid = await client.get("/v1/workflows", params={"has_description": "unknown"})

    assert [workflow["id"] for workflow in first.json()] == [created[0]["id"]]
    assert first.headers["X-Next-Cursor"] == created[0]["id"]
    assert [workflow["id"] for workflow in second.json()] == [created[2]["id"]]
    assert "X-Next-Cursor" not in second.headers
    assert [workflow["id"] for workflow in active_without_description.json()] == [created[1]["id"]]
    assert described_summary.json() == {"total": 2, "counts": {"active": 1, "archived": 1}}
    assert undescribed_summary.json() == {"total": 2, "counts": {"active": 1, "archived": 1}}
    assert invalid.status_code == 422

    async with TestSession() as session:
        direct_described = await list_workflows(
            session,
            Response(),
            name="Description coverage",
            has_description=True,
            order="asc",
        )
        direct_undescribed = await list_workflows(
            session,
            Response(),
            name="Description coverage",
            has_description=False,
            order="asc",
        )
        direct_described_summary = await summarize_workflows(
            session,
            name="Description coverage",
            has_description=True,
        )
        direct_undescribed_summary = await summarize_workflows(
            session,
            name="Description coverage",
            has_description=False,
        )

    assert [workflow.id for workflow in direct_described] == [created[0]["id"], created[2]["id"]]
    assert [workflow.id for workflow in direct_undescribed] == [created[1]["id"], created[3]["id"]]
    assert direct_described_summary.total == 2
    assert direct_undescribed_summary.total == 2


async def test_list_workflows_filters_by_creation_idempotency_key(
    client: AsyncClient,
) -> None:
    payload = {
        "name": "Recoverable writer",
        "definition": {"steps": [{"key": "draft", "type": "llm"}]},
    }
    target = await client.post(
        "/v1/workflows",
        json=payload,
        headers={"Idempotency-Key": "workflow-catalog-request"},
    )
    other = await client.post(
        "/v1/workflows",
        json=payload,
        headers={"Idempotency-Key": "other-workflow-request"},
    )
    assert target.status_code == 201
    assert other.status_code == 201

    archived = await client.post(f"/v1/workflows/{target.json()['id']}/archive")
    assert archived.status_code == 200

    exact = await client.get(
        "/v1/workflows",
        params={"idempotency_key": "workflow-catalog-request"},
    )
    composed = await client.get(
        "/v1/workflows",
        params={
            "idempotency_key": "workflow-catalog-request",
            "name": "Recoverable writer",
            "archived": "true",
            "limit": 1,
        },
    )
    active = await client.get(
        "/v1/workflows",
        params={"idempotency_key": "workflow-catalog-request", "archived": "false"},
    )
    missing = await client.get(
        "/v1/workflows",
        params={"idempotency_key": "missing-workflow-request"},
    )
    wrong_name = await client.get(
        "/v1/workflows",
        params={
            "idempotency_key": "workflow-catalog-request",
            "name": "Another workflow",
        },
    )
    empty = await client.get("/v1/workflows", params={"idempotency_key": ""})
    oversized = await client.get(
        "/v1/workflows",
        params={"idempotency_key": "x" * 256},
    )

    assert exact.status_code == 200
    assert exact.json() == [archived.json()]
    assert "idempotency_key" not in exact.json()[0]
    assert composed.json() == [archived.json()]
    assert "X-Next-Cursor" not in composed.headers
    assert active.json() == []
    assert missing.json() == []
    assert wrong_name.json() == []
    assert empty.status_code == 422
    assert oversized.status_code == 422


async def test_workflow_catalog_filters_creation_key_presence(client: AsyncClient) -> None:
    created: list[dict[str, object]] = []
    for key in ("catalog-key-a", None, "catalog-key-b", None):
        headers = {"Idempotency-Key": key} if key is not None else None
        response = await client.post(
            "/v1/workflows",
            json={
                "name": "Creation key coverage",
                "definition": {"steps": [{"key": "draft", "type": "llm"}]},
            },
            headers=headers,
        )
        assert response.status_code == 201
        created.append(response.json())

    for workflow in created[2:]:
        archived = await client.post(f"/v1/workflows/{workflow['id']}/archive")
        assert archived.status_code == 200

    base_time = datetime(2026, 1, 4, tzinfo=UTC)
    async with TestSession() as session:
        for index, workflow_data in enumerate(created):
            workflow = await session.get(Workflow, workflow_data["id"])
            assert workflow is not None
            workflow.created_at = base_time + timedelta(minutes=index)
        await session.commit()

    first = await client.get(
        "/v1/workflows",
        params={
            "name": "Creation key coverage",
            "has_idempotency_key": "true",
            "order": "asc",
            "limit": 1,
        },
    )
    second = await client.get(
        "/v1/workflows",
        params={
            "name": "Creation key coverage",
            "has_idempotency_key": "true",
            "order": "asc",
            "limit": 1,
            "cursor": first.headers["X-Next-Cursor"],
        },
    )
    active_without_key = await client.get(
        "/v1/workflows",
        params={
            "name": "Creation key coverage",
            "has_idempotency_key": "false",
            "archived": "false",
        },
    )
    contradictory = await client.get(
        "/v1/workflows",
        params={
            "idempotency_key": "catalog-key-a",
            "has_idempotency_key": "false",
        },
    )
    keyed_summary = await client.get(
        "/v1/workflows/summary",
        params={"name": "Creation key coverage", "has_idempotency_key": "true"},
    )
    unkeyed_summary = await client.get(
        "/v1/workflows/summary",
        params={"name": "Creation key coverage", "has_idempotency_key": "false"},
    )
    invalid = await client.get("/v1/workflows", params={"has_idempotency_key": "unknown"})

    assert [workflow["id"] for workflow in first.json()] == [created[0]["id"]]
    assert first.headers["X-Next-Cursor"] == created[0]["id"]
    assert [workflow["id"] for workflow in second.json()] == [created[2]["id"]]
    assert "X-Next-Cursor" not in second.headers
    assert [workflow["id"] for workflow in active_without_key.json()] == [created[1]["id"]]
    assert contradictory.json() == []
    assert keyed_summary.json() == {"total": 2, "counts": {"active": 1, "archived": 1}}
    assert unkeyed_summary.json() == {"total": 2, "counts": {"active": 1, "archived": 1}}
    assert invalid.status_code == 422
    assert all("idempotency_key" not in workflow for workflow in first.json() + second.json())

    async with TestSession() as session:
        direct_keyed = await list_workflows(
            session,
            Response(),
            name="Creation key coverage",
            has_idempotency_key=True,
            order="asc",
        )
        direct_unkeyed = await list_workflows(
            session,
            Response(),
            name="Creation key coverage",
            has_idempotency_key=False,
            order="asc",
        )
        direct_keyed_summary = await summarize_workflows(
            session,
            name="Creation key coverage",
            has_idempotency_key=True,
        )
        direct_unkeyed_summary = await summarize_workflows(
            session,
            name="Creation key coverage",
            has_idempotency_key=False,
        )

    assert [workflow.id for workflow in direct_keyed] == [created[0]["id"], created[2]["id"]]
    assert [workflow.id for workflow in direct_unkeyed] == [created[1]["id"], created[3]["id"]]
    assert direct_keyed_summary.total == 2
    assert direct_unkeyed_summary.total == 2


async def test_list_workflows_filters_by_archive_state(client: AsyncClient) -> None:
    first = await create_workflow(client)
    second = await create_workflow(client)
    active = await client.post(
        "/v1/workflows",
        json={
            "name": "Active only",
            "definition": {"steps": [{"key": "draft", "type": "llm"}]},
        },
    )
    assert active.status_code == 201
    for workflow in (first, second):
        response = await client.post(f"/v1/workflows/{workflow['id']}/archive")
        assert response.status_code == 200

    archived = await client.get("/v1/workflows", params={"archived": "true"})
    available = await client.get("/v1/workflows", params={"archived": "false"})
    matching_name = await client.get(
        "/v1/workflows",
        params={"name": "Writer", "archived": "true"},
    )

    assert archived.status_code == 200
    assert {workflow["id"] for workflow in archived.json()} == {first["id"], second["id"]}
    assert all(workflow["archived_at"] is not None for workflow in archived.json())
    assert available.json() == [active.json()]
    assert {workflow["id"] for workflow in matching_name.json()} == {
        first["id"],
        second["id"],
    }


async def test_summarize_workflows_counts_archive_states_and_filters_by_name(
    client: AsyncClient,
) -> None:
    empty = await client.get("/v1/workflows/summary")
    first = await create_workflow(client)
    await create_workflow(client)
    other = await client.post(
        "/v1/workflows",
        json={
            "name": "Researcher",
            "definition": {"steps": [{"key": "draft", "type": "llm"}]},
        },
    )
    assert other.status_code == 201
    for workflow in (first, other.json()):
        response = await client.post(f"/v1/workflows/{workflow['id']}/archive")
        assert response.status_code == 200

    complete = await client.get("/v1/workflows/summary")
    writers = await client.get("/v1/workflows/summary", params={"name": "Writer"})
    missing = await client.get("/v1/workflows/summary", params={"name": "Missing"})
    invalid = await client.get("/v1/workflows/summary", params={"name": ""})

    assert empty.json() == {"total": 0, "counts": {"active": 0, "archived": 0}}
    assert complete.json() == {"total": 3, "counts": {"active": 1, "archived": 2}}
    assert writers.json() == {"total": 2, "counts": {"active": 1, "archived": 1}}
    assert missing.json() == {"total": 0, "counts": {"active": 0, "archived": 0}}
    assert invalid.status_code == 422


async def test_summarize_workflows_counts_time_bounded_archive_states(
    client: AsyncClient,
) -> None:
    workflows = [await create_workflow(client) for _ in range(4)]
    for index in (0, 2):
        response = await client.post(f"/v1/workflows/{workflows[index]['id']}/archive")
        assert response.status_code == 200

    base_time = datetime(2026, 1, 2, tzinfo=UTC)
    async with TestSession() as session:
        for offset, workflow_data in enumerate(workflows):
            workflow = await session.get(Workflow, workflow_data["id"])
            assert workflow is not None
            workflow.created_at = base_time + timedelta(minutes=offset)
        await session.commit()

    bounded = await client.get(
        "/v1/workflows/summary",
        params={
            "created_from": "2026-01-02T01:01:00+01:00",
            "created_before": "2026-01-02T00:04:00Z",
        },
    )
    empty = await client.get(
        "/v1/workflows/summary",
        params={"created_from": "2026-01-02T00:10:00Z"},
    )
    reversed_range = await client.get(
        "/v1/workflows/summary",
        params={
            "created_from": "2026-01-02T00:04:00Z",
            "created_before": "2026-01-02T00:01:00Z",
        },
    )
    naive = await client.get(
        "/v1/workflows/summary",
        params={"created_before": "2026-01-02T00:04:00"},
    )

    assert bounded.json() == {"total": 3, "counts": {"active": 2, "archived": 1}}
    assert empty.json() == {"total": 0, "counts": {"active": 0, "archived": 0}}
    assert reversed_range.status_code == 422
    assert reversed_range.json()["detail"]["code"] == "invalid_workflow_time_range"
    assert naive.status_code == 422
    assert naive.json() == {
        "detail": {
            "code": "invalid_workflow_time_range",
            "reason": "timezone_required",
            "field": "created_before",
        }
    }


async def test_summarize_workflows_counts_archive_time_window(
    client: AsyncClient,
) -> None:
    workflows = [await create_workflow(client) for _ in range(4)]
    for workflow in workflows[:3]:
        response = await client.post(f"/v1/workflows/{workflow['id']}/archive")
        assert response.status_code == 200

    base_time = datetime(2026, 1, 2, tzinfo=UTC)
    async with TestSession() as session:
        for offset, workflow_data in enumerate(workflows):
            workflow = await session.get(Workflow, workflow_data["id"])
            assert workflow is not None
            workflow.created_at = base_time + timedelta(minutes=offset)
            if workflow.archived_at is not None:
                workflow.archived_at = base_time + timedelta(hours=offset)
        await session.commit()

    archive_bounds = {
        "archived_from": "2026-01-02T02:00:00+01:00",
        "archived_before": "2026-01-02T03:00:00Z",
    }
    bounded = await client.get(
        "/v1/workflows/summary",
        params={"name": "Writer", **archive_bounds},
    )
    composed = await client.get(
        "/v1/workflows/summary",
        params={
            "name": "Writer",
            "created_from": "2026-01-02T00:02:00Z",
            **archive_bounds,
        },
    )
    empty = await client.get(
        "/v1/workflows/summary",
        params={"archived_from": "2026-01-02T10:00:00Z"},
    )
    reversed_range = await client.get(
        "/v1/workflows/summary",
        params={
            "archived_from": "2026-01-02T04:00:00Z",
            "archived_before": "2026-01-02T01:00:00Z",
        },
    )
    naive = await client.get(
        "/v1/workflows/summary",
        params={"archived_before": "2026-01-02T03:00:00"},
    )

    assert bounded.json() == {"total": 2, "counts": {"active": 0, "archived": 2}}
    assert composed.json() == {"total": 1, "counts": {"active": 0, "archived": 1}}
    assert empty.json() == {"total": 0, "counts": {"active": 0, "archived": 0}}
    assert reversed_range.status_code == 422
    assert reversed_range.json() == {
        "detail": {
            "code": "invalid_workflow_archive_time_range",
            "reason": "archived_from_must_precede_archived_before",
        }
    }
    assert naive.status_code == 422
    assert naive.json() == {
        "detail": {
            "code": "invalid_workflow_archive_time_range",
            "reason": "timezone_required",
            "field": "archived_before",
        }
    }


async def test_list_workflows_rejects_invalid_name_filter(client: AsyncClient) -> None:
    assert (await client.get("/v1/workflows", params={"name": ""})).status_code == 422
    assert (await client.get("/v1/workflows", params={"name": "x" * 121})).status_code == 422

    invalid_archive_state = await client.get("/v1/workflows", params={"archived": "not-a-boolean"})
    assert invalid_archive_state.status_code == 422


async def test_list_workflows_supports_opt_in_cursor_pagination(client: AsyncClient) -> None:
    for index in range(3):
        response = await client.post(
            "/v1/workflows",
            json={
                "name": "Paginated",
                "description": str(index),
                "definition": {"steps": [{"key": "draft", "type": "llm"}]},
            },
        )
        assert response.status_code == 201

    complete = await client.get(
        "/v1/workflows",
        params={"name": "Paginated", "archived": "false"},
    )
    expected_ids = [workflow["id"] for workflow in complete.json()]

    first_page = await client.get(
        "/v1/workflows",
        params={"name": "Paginated", "archived": "false", "limit": 2},
    )
    next_cursor = first_page.headers.get("X-Next-Cursor")

    assert first_page.status_code == 200
    assert [workflow["id"] for workflow in first_page.json()] == expected_ids[:2]
    assert next_cursor == expected_ids[1]

    final_page = await client.get(
        "/v1/workflows",
        params={
            "name": "Paginated",
            "archived": "false",
            "limit": 2,
            "cursor": next_cursor,
        },
    )

    assert final_page.status_code == 200
    assert [workflow["id"] for workflow in final_page.json()] == expected_ids[2:]
    assert "X-Next-Cursor" not in final_page.headers


async def test_list_workflows_supports_ascending_order_with_cursor(
    client: AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    base_time = datetime(2026, 1, 2, tzinfo=UTC)
    workflow_ids = [f"00000000-0000-0000-0000-0000000001{index:02d}" for index in range(1, 5)]
    async with TestSession() as session:
        session.add_all(
            [
                Workflow(
                    id=workflow_id,
                    name="Ascending catalog",
                    description=str(index),
                    definition={"steps": [{"key": "draft", "type": "llm"}]},
                    created_at=base_time + timedelta(minutes=max(index - 2, 0)),
                )
                for index, workflow_id in enumerate(workflow_ids)
            ]
        )
        await session.commit()

    default_order = await client.get(
        "/v1/workflows",
        params={"name": "Ascending catalog"},
    )
    first_page = await client.get(
        "/v1/workflows",
        params={"name": "Ascending catalog", "order": "asc", "limit": 2},
    )
    cursor = first_page.headers.get("X-Next-Cursor")
    second_page = await client.get(
        "/v1/workflows",
        params={
            "name": "Ascending catalog",
            "order": "asc",
            "limit": 2,
            "cursor": cursor,
        },
    )

    assert [workflow["id"] for workflow in default_order.json()] == list(reversed(workflow_ids))
    assert [workflow["id"] for workflow in first_page.json()] == workflow_ids[:2]
    assert cursor == workflow_ids[1]
    assert [workflow["id"] for workflow in second_page.json()] == workflow_ids[2:]
    assert "X-Next-Cursor" not in second_page.headers

    async with TestSession() as session:
        monkeypatch.setattr(session.get_bind().dialect, "name", "postgresql")
        native_page = await list_workflows(
            session,
            Response(),
            name="Ascending catalog",
            order="asc",
            limit=2,
            cursor=workflow_ids[1],
        )

    assert [workflow.id for workflow in native_page] == workflow_ids[2:]


async def test_list_workflows_filters_by_creation_time_with_catalog_filters_and_cursor(
    client: AsyncClient,
) -> None:
    workflows: list[dict[str, object]] = []
    for index in range(5):
        response = await client.post(
            "/v1/workflows",
            json={
                "name": "Windowed",
                "description": str(index),
                "definition": {"steps": [{"key": "draft", "type": "llm"}]},
            },
        )
        assert response.status_code == 201
        workflows.append(response.json())

    for index in (0, 2):
        response = await client.post(f"/v1/workflows/{workflows[index]['id']}/archive")
        assert response.status_code == 200

    base_time = datetime(2026, 1, 2, tzinfo=UTC)
    async with TestSession() as session:
        for offset, workflow_data in enumerate(workflows):
            workflow = await session.get(Workflow, workflow_data["id"])
            assert workflow is not None
            workflow.created_at = base_time + timedelta(minutes=offset)
        await session.commit()

    boundary = await client.get(
        "/v1/workflows",
        params={
            "name": "Windowed",
            "archived": "false",
            "created_from": "2026-01-02T01:01:00+01:00",
            "created_before": "2026-01-02T00:04:00Z",
        },
    )
    page_params = {
        "name": "Windowed",
        "archived": "false",
        "created_from": "2026-01-02T00:01:00Z",
        "created_before": "2026-01-02T00:05:00Z",
        "limit": 2,
    }
    first = await client.get("/v1/workflows", params=page_params)
    cursor = first.headers.get("X-Next-Cursor")
    second = await client.get("/v1/workflows", params={**page_params, "cursor": cursor})

    assert [workflow["description"] for workflow in boundary.json()] == ["3", "1"]
    assert [workflow["description"] for workflow in first.json()] == ["4", "3"]
    assert cursor == first.json()[-1]["id"]
    assert [workflow["description"] for workflow in second.json()] == ["1"]
    assert "X-Next-Cursor" not in second.headers


async def test_list_workflows_rejects_invalid_creation_time_ranges(client: AsyncClient) -> None:
    reversed_range = await client.get(
        "/v1/workflows",
        params={
            "created_from": "2026-01-02T00:00:00Z",
            "created_before": "2026-01-01T00:00:00Z",
        },
    )
    naive = await client.get(
        "/v1/workflows",
        params={"created_from": "2026-01-01T00:00:00"},
    )

    assert reversed_range.status_code == 422
    assert reversed_range.json() == {
        "detail": {
            "code": "invalid_workflow_time_range",
            "reason": "created_from_must_precede_created_before",
        }
    }
    assert naive.status_code == 422
    assert naive.json() == {
        "detail": {
            "code": "invalid_workflow_time_range",
            "reason": "timezone_required",
            "field": "created_from",
        }
    }


async def test_list_workflows_filters_by_archive_time_with_catalog_filters_and_cursor(
    client: AsyncClient,
) -> None:
    workflows: list[dict[str, object]] = []
    for index in range(5):
        response = await client.post(
            "/v1/workflows",
            json={
                "name": "Archive window",
                "description": str(index),
                "definition": {"steps": [{"key": "draft", "type": "llm"}]},
            },
        )
        assert response.status_code == 201
        workflows.append(response.json())

    for workflow in workflows[:4]:
        response = await client.post(f"/v1/workflows/{workflow['id']}/archive")
        assert response.status_code == 200

    base_time = datetime(2026, 1, 2, tzinfo=UTC)
    async with TestSession() as session:
        for offset, workflow_data in enumerate(workflows):
            workflow = await session.get(Workflow, workflow_data["id"])
            assert workflow is not None
            workflow.created_at = base_time + timedelta(minutes=offset)
            if workflow.archived_at is not None:
                workflow.archived_at = base_time + timedelta(hours=offset)
        await session.commit()

    params = {
        "name": "Archive window",
        "archived_from": "2026-01-02T02:00:00+01:00",
        "archived_before": "2026-01-02T03:00:00Z",
        "limit": 1,
    }
    first = await client.get("/v1/workflows", params=params)
    cursor = first.headers.get("X-Next-Cursor")
    second = await client.get("/v1/workflows", params={**params, "cursor": cursor})
    active = await client.get(
        "/v1/workflows",
        params={**params, "archived": "false", "limit": 100},
    )

    assert [workflow["description"] for workflow in first.json()] == ["2"]
    assert cursor == first.json()[0]["id"]
    assert [workflow["description"] for workflow in second.json()] == ["1"]
    assert "X-Next-Cursor" not in second.headers
    assert active.json() == []


async def test_list_workflows_rejects_invalid_archive_time_ranges(client: AsyncClient) -> None:
    reversed_range = await client.get(
        "/v1/workflows",
        params={
            "archived_from": "2026-01-02T00:00:00Z",
            "archived_before": "2026-01-01T00:00:00Z",
        },
    )
    naive = await client.get(
        "/v1/workflows",
        params={"archived_from": "2026-01-01T00:00:00"},
    )

    assert reversed_range.status_code == 422
    assert reversed_range.json() == {
        "detail": {
            "code": "invalid_workflow_archive_time_range",
            "reason": "archived_from_must_precede_archived_before",
        }
    }
    assert naive.status_code == 422
    assert naive.json() == {
        "detail": {
            "code": "invalid_workflow_archive_time_range",
            "reason": "timezone_required",
            "field": "archived_from",
        }
    }


async def test_list_workflows_builds_native_datetime_predicates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with TestSession() as session:
        monkeypatch.setattr(session.get_bind().dialect, "name", "postgresql")
        workflows = await list_workflows(
            session,
            Response(),
            name=None,
            archived=None,
            created_from=datetime(2026, 1, 1, tzinfo=UTC),
            created_before=datetime(2026, 2, 1, tzinfo=UTC),
            archived_from=datetime(2026, 1, 2, tzinfo=UTC),
            archived_before=datetime(2026, 1, 31, tzinfo=UTC),
            limit=None,
            cursor=None,
        )

    assert workflows == []


async def test_summarize_workflows_builds_native_datetime_predicates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with TestSession() as session:
        monkeypatch.setattr(session.get_bind().dialect, "name", "postgresql")
        summary = await summarize_workflows(
            session,
            name=None,
            created_from=datetime(2026, 1, 1, tzinfo=UTC),
            created_before=datetime(2026, 2, 1, tzinfo=UTC),
            archived_from=datetime(2026, 1, 2, tzinfo=UTC),
            archived_before=datetime(2026, 1, 31, tzinfo=UTC),
        )

    assert summary.model_dump() == {
        "total": 0,
        "counts": {"active": 0, "archived": 0},
    }


async def test_list_workflows_rejects_invalid_pagination(client: AsyncClient) -> None:
    missing_limit = await client.get("/v1/workflows", params={"cursor": "missing"})
    invalid_cursor = await client.get(
        "/v1/workflows",
        params={"limit": 20, "cursor": "missing"},
    )

    assert missing_limit.status_code == 422
    assert missing_limit.json() == {"detail": {"code": "workflow_pagination_limit_required"}}
    assert invalid_cursor.status_code == 422
    assert invalid_cursor.json() == {"detail": {"code": "invalid_workflow_cursor"}}
    assert (await client.get("/v1/workflows", params={"limit": 0})).status_code == 422
    assert (await client.get("/v1/workflows", params={"limit": 101})).status_code == 422
    assert (await client.get("/v1/workflows", params={"order": "oldest"})).status_code == 422


async def test_summarize_workflow_runs_counts_statuses_without_loading_history(
    client: AsyncClient,
) -> None:
    workflow = await create_workflow(client)
    empty_workflow = await create_workflow(client)
    async with TestSession() as session:
        session.add_all(
            [
                WorkflowRun(workflow_id=workflow["id"], status=RunStatus.pending),
                WorkflowRun(workflow_id=workflow["id"], status=RunStatus.pending),
                WorkflowRun(workflow_id=workflow["id"], status=RunStatus.waiting),
                WorkflowRun(workflow_id=workflow["id"], status=RunStatus.completed),
                WorkflowRun(workflow_id=workflow["id"], status=RunStatus.failed),
            ]
        )
        await session.commit()

    response = await client.get(f"/v1/workflows/{workflow['id']}/runs/summary")
    empty_response = await client.get(f"/v1/workflows/{empty_workflow['id']}/runs/summary")

    assert response.status_code == 200
    assert response.json() == {
        "workflow_id": workflow["id"],
        "total": 5,
        "counts": {
            "pending": 2,
            "running": 0,
            "waiting": 1,
            "completed": 1,
            "failed": 1,
        },
    }
    assert empty_response.json() == {
        "workflow_id": empty_workflow["id"],
        "total": 0,
        "counts": {
            "pending": 0,
            "running": 0,
            "waiting": 0,
            "completed": 0,
            "failed": 0,
        },
    }


async def test_summarize_workflow_runs_rejects_unknown_workflow(client: AsyncClient) -> None:
    response = await client.get("/v1/workflows/not-found/runs/summary")

    assert response.status_code == 404
    assert response.json() == {"detail": "Workflow not found"}


async def test_list_workflow_recovery_events_across_runs(client: AsyncClient) -> None:
    workflow = await create_workflow(client)
    empty_workflow = await create_workflow(client)
    foreign_workflow = await create_workflow(client)
    base_time = datetime(2026, 12, 2, tzinfo=UTC)

    async with TestSession() as session:
        first_run = WorkflowRun(workflow_id=workflow["id"], status=RunStatus.failed)
        second_run = WorkflowRun(workflow_id=workflow["id"], status=RunStatus.pending)
        foreign_run = WorkflowRun(workflow_id=foreign_workflow["id"], status=RunStatus.failed)
        session.add_all([first_run, second_run, foreign_run])
        await session.flush()
        session.add_all(
            [
                WorkflowRunRecoveryEvent(
                    id="00000000-0000-0000-0000-000000000002",
                    run_id=second_run.id,
                    outcome=RunRecoveryOutcome.failed,
                    expired_lease_owner="worker-b",
                    lease_expired_at=base_time - timedelta(minutes=1),
                    created_at=base_time,
                ),
                WorkflowRunRecoveryEvent(
                    id="00000000-0000-0000-0000-000000000001",
                    run_id=first_run.id,
                    outcome=RunRecoveryOutcome.requeued,
                    expired_lease_owner="worker-a",
                    lease_expired_at=base_time - timedelta(minutes=2),
                    created_at=base_time,
                ),
                WorkflowRunRecoveryEvent(
                    id="00000000-0000-0000-0000-000000000003",
                    run_id=first_run.id,
                    outcome=RunRecoveryOutcome.failed,
                    expired_lease_owner="worker-b",
                    lease_expired_at=base_time,
                    created_at=base_time + timedelta(minutes=1),
                ),
                WorkflowRunRecoveryEvent(
                    id="00000000-0000-0000-0000-000000000000",
                    run_id=foreign_run.id,
                    outcome=RunRecoveryOutcome.requeued,
                    expired_lease_owner="worker-b",
                    lease_expired_at=base_time - timedelta(minutes=3),
                    created_at=base_time - timedelta(minutes=1),
                ),
            ]
        )
        await session.commit()

    response = await client.get(f"/v1/workflows/{workflow['id']}/recovery-events")
    first_page = await client.get(
        f"/v1/workflows/{workflow['id']}/recovery-events",
        params={"limit": 2},
    )
    cursor = first_page.headers.get("X-Next-Cursor")
    second_page = await client.get(
        f"/v1/workflows/{workflow['id']}/recovery-events",
        params={"limit": 2, "cursor": cursor},
    )
    missing_limit = await client.get(
        f"/v1/workflows/{workflow['id']}/recovery-events",
        params={"cursor": cursor},
    )
    invalid_cursor = await client.get(
        f"/v1/workflows/{workflow['id']}/recovery-events",
        params={"limit": 2, "cursor": "missing"},
    )
    foreign_cursor = await client.get(
        f"/v1/workflows/{workflow['id']}/recovery-events",
        params={"limit": 2, "cursor": "00000000-0000-0000-0000-000000000000"},
    )
    requeued = await client.get(
        f"/v1/workflows/{workflow['id']}/recovery-events",
        params={"outcome": "requeued"},
    )
    first_failed = await client.get(
        f"/v1/workflows/{workflow['id']}/recovery-events",
        params={"outcome": "failed", "limit": 1},
    )
    failed_cursor = first_failed.headers.get("X-Next-Cursor")
    second_failed = await client.get(
        f"/v1/workflows/{workflow['id']}/recovery-events",
        params={"outcome": "failed", "limit": 1, "cursor": failed_cursor},
    )
    first_worker_b = await client.get(
        f"/v1/workflows/{workflow['id']}/recovery-events",
        params={"expired_lease_owner": "worker-b", "outcome": "failed", "limit": 1},
    )
    worker_b_cursor = first_worker_b.headers.get("X-Next-Cursor")
    second_worker_b = await client.get(
        f"/v1/workflows/{workflow['id']}/recovery-events",
        params={
            "expired_lease_owner": "worker-b",
            "outcome": "failed",
            "limit": 1,
            "cursor": worker_b_cursor,
        },
    )
    worker_a = await client.get(
        f"/v1/workflows/{workflow['id']}/recovery-events",
        params={"expired_lease_owner": "worker-a"},
    )
    wrong_case_worker = await client.get(
        f"/v1/workflows/{workflow['id']}/recovery-events",
        params={"expired_lease_owner": "Worker-B"},
    )
    missing_worker = await client.get(
        f"/v1/workflows/{workflow['id']}/recovery-events",
        params={"expired_lease_owner": "missing-worker"},
    )
    invalid_outcome = await client.get(
        f"/v1/workflows/{workflow['id']}/recovery-events",
        params={"outcome": "unknown"},
    )
    empty = await client.get(f"/v1/workflows/{empty_workflow['id']}/recovery-events")
    missing = await client.get("/v1/workflows/not-found/recovery-events")

    assert response.status_code == 200
    assert [event["id"] for event in response.json()] == [
        "00000000-0000-0000-0000-000000000001",
        "00000000-0000-0000-0000-000000000002",
        "00000000-0000-0000-0000-000000000003",
    ]
    assert [event["run_id"] for event in response.json()] == [
        first_run.id,
        second_run.id,
        first_run.id,
    ]
    assert [event["outcome"] for event in response.json()] == [
        "requeued",
        "failed",
        "failed",
    ]
    assert [event["id"] for event in first_page.json()] == [
        "00000000-0000-0000-0000-000000000001",
        "00000000-0000-0000-0000-000000000002",
    ]
    assert cursor == "00000000-0000-0000-0000-000000000002"
    assert [event["id"] for event in second_page.json()] == ["00000000-0000-0000-0000-000000000003"]
    assert "X-Next-Cursor" not in second_page.headers
    assert missing_limit.status_code == 422
    assert missing_limit.json() == {
        "detail": {"code": "workflow_recovery_event_pagination_limit_required"}
    }
    assert invalid_cursor.status_code == 422
    assert invalid_cursor.json() == {"detail": {"code": "invalid_workflow_recovery_event_cursor"}}
    assert foreign_cursor.status_code == 422
    assert foreign_cursor.json() == {"detail": {"code": "invalid_workflow_recovery_event_cursor"}}
    assert [event["id"] for event in requeued.json()] == ["00000000-0000-0000-0000-000000000001"]
    assert [event["id"] for event in first_failed.json()] == [
        "00000000-0000-0000-0000-000000000002"
    ]
    assert failed_cursor == "00000000-0000-0000-0000-000000000002"
    assert [event["id"] for event in second_failed.json()] == [
        "00000000-0000-0000-0000-000000000003"
    ]
    assert "X-Next-Cursor" not in second_failed.headers
    assert [event["id"] for event in first_worker_b.json()] == [
        "00000000-0000-0000-0000-000000000002"
    ]
    assert worker_b_cursor == "00000000-0000-0000-0000-000000000002"
    assert [event["id"] for event in second_worker_b.json()] == [
        "00000000-0000-0000-0000-000000000003"
    ]
    assert "X-Next-Cursor" not in second_worker_b.headers
    assert [event["id"] for event in worker_a.json()] == ["00000000-0000-0000-0000-000000000001"]
    assert wrong_case_worker.json() == []
    assert missing_worker.json() == []
    assert invalid_outcome.status_code == 422
    assert (
        await client.get(
            f"/v1/workflows/{workflow['id']}/recovery-events",
            params={"expired_lease_owner": ""},
        )
    ).status_code == 422
    assert (
        await client.get(
            f"/v1/workflows/{workflow['id']}/recovery-events",
            params={"expired_lease_owner": "w" * 256},
        )
    ).status_code == 422
    assert (
        await client.get(
            f"/v1/workflows/{workflow['id']}/recovery-events",
            params={"limit": 0},
        )
    ).status_code == 422
    assert (
        await client.get(
            f"/v1/workflows/{workflow['id']}/recovery-events",
            params={"limit": 101},
        )
    ).status_code == 422
    assert empty.json() == []
    assert missing.status_code == 404
    assert missing.json() == {"detail": "Workflow not found"}


async def test_list_workflow_recovery_events_by_recovery_time(client: AsyncClient) -> None:
    workflow = await create_workflow(client)
    foreign_workflow = await create_workflow(client)
    base_time = datetime(2026, 12, 6, tzinfo=UTC)

    async with TestSession() as session:
        first_run = WorkflowRun(workflow_id=workflow["id"], status=RunStatus.failed)
        second_run = WorkflowRun(workflow_id=workflow["id"], status=RunStatus.failed)
        foreign_run = WorkflowRun(workflow_id=foreign_workflow["id"], status=RunStatus.failed)
        session.add_all([first_run, second_run, foreign_run])
        await session.flush()
        session.add_all(
            [
                WorkflowRunRecoveryEvent(
                    id="00000000-0000-0000-0000-000000000011",
                    run_id=first_run.id,
                    outcome=RunRecoveryOutcome.requeued,
                    expired_lease_owner="worker-a",
                    lease_expired_at=base_time - timedelta(minutes=1),
                    created_at=base_time,
                ),
                WorkflowRunRecoveryEvent(
                    id="00000000-0000-0000-0000-000000000012",
                    run_id=second_run.id,
                    outcome=RunRecoveryOutcome.failed,
                    expired_lease_owner="worker-b",
                    lease_expired_at=base_time,
                    created_at=base_time + timedelta(minutes=1),
                ),
                WorkflowRunRecoveryEvent(
                    id="00000000-0000-0000-0000-000000000013",
                    run_id=first_run.id,
                    outcome=RunRecoveryOutcome.failed,
                    expired_lease_owner="worker-b",
                    lease_expired_at=base_time + timedelta(minutes=1),
                    created_at=base_time + timedelta(minutes=2),
                ),
                WorkflowRunRecoveryEvent(
                    id="00000000-0000-0000-0000-000000000010",
                    run_id=foreign_run.id,
                    outcome=RunRecoveryOutcome.failed,
                    expired_lease_owner="worker-b",
                    lease_expired_at=base_time,
                    created_at=base_time + timedelta(minutes=1),
                ),
            ]
        )
        await session.commit()

    url = f"/v1/workflows/{workflow['id']}/recovery-events"
    bounded = await client.get(
        url,
        params={
            "created_from": "2026-12-06T01:01:00+01:00",
            "created_before": "2026-12-06T00:02:00Z",
        },
    )
    page_params = {
        "expired_lease_owner": "worker-b",
        "outcome": "failed",
        "created_from": "2026-12-06T00:01:00Z",
        "created_before": "2026-12-06T00:03:00Z",
        "limit": 1,
    }
    first_page = await client.get(url, params=page_params)
    cursor = first_page.headers.get("X-Next-Cursor")
    second_page = await client.get(url, params={**page_params, "cursor": cursor})
    empty = await client.get(
        url,
        params={
            "created_from": "2026-12-06T00:03:00Z",
            "created_before": "2026-12-06T00:04:00Z",
        },
    )
    reversed_range = await client.get(
        url,
        params={
            "created_from": "2026-12-06T00:03:00Z",
            "created_before": "2026-12-06T00:01:00Z",
        },
    )
    naive_bound = await client.get(url, params={"created_from": "2026-12-06T00:01:00"})

    assert [event["id"] for event in bounded.json()] == ["00000000-0000-0000-0000-000000000012"]
    assert [event["id"] for event in first_page.json()] == ["00000000-0000-0000-0000-000000000012"]
    assert cursor == "00000000-0000-0000-0000-000000000012"
    assert [event["id"] for event in second_page.json()] == ["00000000-0000-0000-0000-000000000013"]
    assert "X-Next-Cursor" not in second_page.headers
    assert empty.json() == []
    assert reversed_range.status_code == 422
    assert reversed_range.json() == {
        "detail": {
            "code": "invalid_workflow_recovery_event_time_range",
            "reason": "created_from_must_precede_created_before",
        }
    }
    assert naive_bound.status_code == 422
    assert naive_bound.json() == {
        "detail": {
            "code": "invalid_workflow_recovery_event_time_range",
            "reason": "timezone_required",
            "field": "created_from",
        }
    }


async def test_list_workflow_recovery_events_by_lease_expiry(client: AsyncClient) -> None:
    workflow = await create_workflow(client)
    foreign_workflow = await create_workflow(client)
    base_time = datetime(2026, 12, 7, tzinfo=UTC)

    async with TestSession() as session:
        first_run = WorkflowRun(workflow_id=workflow["id"], status=RunStatus.failed)
        second_run = WorkflowRun(workflow_id=workflow["id"], status=RunStatus.failed)
        foreign_run = WorkflowRun(workflow_id=foreign_workflow["id"], status=RunStatus.failed)
        session.add_all([first_run, second_run, foreign_run])
        await session.flush()
        session.add_all(
            [
                WorkflowRunRecoveryEvent(
                    id="00000000-0000-0000-0000-000000000021",
                    run_id=first_run.id,
                    outcome=RunRecoveryOutcome.requeued,
                    expired_lease_owner="worker-a",
                    lease_expired_at=base_time + timedelta(minutes=4),
                    created_at=base_time + timedelta(hours=1),
                ),
                WorkflowRunRecoveryEvent(
                    id="00000000-0000-0000-0000-000000000022",
                    run_id=second_run.id,
                    outcome=RunRecoveryOutcome.failed,
                    expired_lease_owner="worker-a",
                    lease_expired_at=base_time + timedelta(minutes=1),
                    created_at=base_time + timedelta(hours=1, minutes=1),
                ),
                WorkflowRunRecoveryEvent(
                    id="00000000-0000-0000-0000-000000000023",
                    run_id=first_run.id,
                    outcome=RunRecoveryOutcome.failed,
                    expired_lease_owner="worker-b",
                    lease_expired_at=base_time + timedelta(minutes=3),
                    created_at=base_time + timedelta(hours=1, minutes=2),
                ),
                WorkflowRunRecoveryEvent(
                    id="00000000-0000-0000-0000-000000000024",
                    run_id=second_run.id,
                    outcome=RunRecoveryOutcome.requeued,
                    expired_lease_owner="worker-a",
                    lease_expired_at=base_time + timedelta(minutes=2),
                    created_at=base_time + timedelta(hours=1, minutes=3),
                ),
                WorkflowRunRecoveryEvent(
                    id="00000000-0000-0000-0000-000000000025",
                    run_id=first_run.id,
                    outcome=RunRecoveryOutcome.failed,
                    expired_lease_owner="worker-a",
                    lease_expired_at=base_time + timedelta(minutes=5),
                    created_at=base_time + timedelta(hours=1, minutes=4),
                ),
                WorkflowRunRecoveryEvent(
                    id="00000000-0000-0000-0000-000000000020",
                    run_id=foreign_run.id,
                    outcome=RunRecoveryOutcome.requeued,
                    expired_lease_owner="worker-a",
                    lease_expired_at=base_time + timedelta(minutes=2),
                    created_at=base_time + timedelta(hours=1, minutes=2),
                ),
            ]
        )
        await session.commit()

    url = f"/v1/workflows/{workflow['id']}/recovery-events"
    bounds = {
        "lease_expired_from": "2026-12-07T01:01:00+01:00",
        "lease_expired_before": "2026-12-07T00:05:00Z",
    }
    bounded = await client.get(url, params=bounds)
    filters = {
        **bounds,
        "expired_lease_owner": "worker-a",
        "outcome": "requeued",
        "created_from": "2026-12-07T01:00:00Z",
        "created_before": "2026-12-07T01:04:00Z",
        "limit": 1,
    }
    first_page = await client.get(url, params=filters)
    cursor = first_page.headers.get("X-Next-Cursor")
    second_page = await client.get(url, params={**filters, "cursor": cursor})
    empty = await client.get(
        url,
        params={
            "lease_expired_from": "2026-12-07T00:06:00Z",
            "lease_expired_before": "2026-12-07T00:07:00Z",
        },
    )
    reversed_range = await client.get(
        url,
        params={
            "lease_expired_from": "2026-12-07T00:05:00Z",
            "lease_expired_before": "2026-12-07T00:01:00Z",
        },
    )
    naive_bound = await client.get(
        url,
        params={"lease_expired_from": "2026-12-07T00:01:00"},
    )

    assert [event["id"] for event in bounded.json()] == [
        "00000000-0000-0000-0000-000000000021",
        "00000000-0000-0000-0000-000000000022",
        "00000000-0000-0000-0000-000000000023",
        "00000000-0000-0000-0000-000000000024",
    ]
    assert [event["id"] for event in first_page.json()] == ["00000000-0000-0000-0000-000000000021"]
    assert cursor == "00000000-0000-0000-0000-000000000021"
    assert [event["id"] for event in second_page.json()] == ["00000000-0000-0000-0000-000000000024"]
    assert "X-Next-Cursor" not in second_page.headers
    assert empty.json() == []
    assert reversed_range.status_code == 422
    assert reversed_range.json() == {
        "detail": {
            "code": "invalid_workflow_recovery_event_lease_expiry_range",
            "reason": "lease_expired_from_must_precede_lease_expired_before",
        }
    }
    assert naive_bound.status_code == 422
    assert naive_bound.json() == {
        "detail": {
            "code": "invalid_workflow_recovery_event_lease_expiry_range",
            "reason": "timezone_required",
            "field": "lease_expired_from",
        }
    }


async def test_list_workflow_recovery_events_in_descending_order(client: AsyncClient) -> None:
    workflow = await create_workflow(client)
    foreign_workflow = await create_workflow(client)
    base_time = datetime(2026, 12, 8, tzinfo=UTC)

    async with TestSession() as session:
        first_run = WorkflowRun(workflow_id=workflow["id"], status=RunStatus.failed)
        second_run = WorkflowRun(workflow_id=workflow["id"], status=RunStatus.failed)
        foreign_run = WorkflowRun(workflow_id=foreign_workflow["id"], status=RunStatus.failed)
        session.add_all([first_run, second_run, foreign_run])
        await session.flush()
        session.add_all(
            [
                WorkflowRunRecoveryEvent(
                    id="00000000-0000-0000-0000-000000000031",
                    run_id=first_run.id,
                    outcome=RunRecoveryOutcome.failed,
                    expired_lease_owner="worker-a",
                    lease_expired_at=base_time - timedelta(minutes=1),
                    created_at=base_time,
                ),
                WorkflowRunRecoveryEvent(
                    id="00000000-0000-0000-0000-000000000032",
                    run_id=second_run.id,
                    outcome=RunRecoveryOutcome.failed,
                    expired_lease_owner="worker-a",
                    lease_expired_at=base_time - timedelta(minutes=2),
                    created_at=base_time,
                ),
                WorkflowRunRecoveryEvent(
                    id="00000000-0000-0000-0000-000000000033",
                    run_id=first_run.id,
                    outcome=RunRecoveryOutcome.failed,
                    expired_lease_owner="worker-a",
                    lease_expired_at=base_time,
                    created_at=base_time + timedelta(minutes=1),
                ),
                WorkflowRunRecoveryEvent(
                    id="00000000-0000-0000-0000-000000000034",
                    run_id=second_run.id,
                    outcome=RunRecoveryOutcome.failed,
                    expired_lease_owner="worker-a",
                    lease_expired_at=base_time + timedelta(minutes=1),
                    created_at=base_time + timedelta(minutes=2),
                ),
                WorkflowRunRecoveryEvent(
                    id="00000000-0000-0000-0000-000000000030",
                    run_id=foreign_run.id,
                    outcome=RunRecoveryOutcome.failed,
                    expired_lease_owner="worker-a",
                    lease_expired_at=base_time,
                    created_at=base_time + timedelta(minutes=3),
                ),
            ]
        )
        await session.commit()

    url = f"/v1/workflows/{workflow['id']}/recovery-events"
    params = {
        "outcome": "failed",
        "expired_lease_owner": "worker-a",
        "created_from": "2026-12-08T00:00:00Z",
        "created_before": "2026-12-08T00:03:00Z",
        "lease_expired_from": "2026-12-07T23:58:00Z",
        "lease_expired_before": "2026-12-08T00:02:00Z",
        "order": "desc",
        "limit": 2,
    }
    first_page = await client.get(url, params=params)
    cursor = first_page.headers.get("X-Next-Cursor")
    second_page = await client.get(url, params={**params, "cursor": cursor})
    invalid_order = await client.get(url, params={"order": "newest"})

    assert [event["id"] for event in first_page.json()] == [
        "00000000-0000-0000-0000-000000000034",
        "00000000-0000-0000-0000-000000000033",
    ]
    assert cursor == "00000000-0000-0000-0000-000000000033"
    assert [event["id"] for event in second_page.json()] == [
        "00000000-0000-0000-0000-000000000032",
        "00000000-0000-0000-0000-000000000031",
    ]
    assert "X-Next-Cursor" not in second_page.headers
    assert invalid_order.status_code == 422


async def test_summarize_workflow_recovery_events_across_runs(
    client: AsyncClient,
) -> None:
    workflow = await create_workflow(client)
    empty_workflow = await create_workflow(client)
    foreign_workflow = await create_workflow(client)
    base_time = datetime(2026, 11, 29, tzinfo=UTC)

    async with TestSession() as session:
        first_run = WorkflowRun(workflow_id=workflow["id"], status=RunStatus.failed)
        second_run = WorkflowRun(workflow_id=workflow["id"], status=RunStatus.pending)
        foreign_run = WorkflowRun(workflow_id=foreign_workflow["id"], status=RunStatus.failed)
        session.add_all([first_run, second_run, foreign_run])
        await session.flush()
        session.add_all(
            [
                WorkflowRunRecoveryEvent(
                    run_id=first_run.id,
                    outcome=RunRecoveryOutcome.requeued,
                    expired_lease_owner="worker-a",
                    lease_expired_at=base_time - timedelta(minutes=1),
                    created_at=base_time,
                ),
                WorkflowRunRecoveryEvent(
                    run_id=first_run.id,
                    outcome=RunRecoveryOutcome.failed,
                    expired_lease_owner="worker-b",
                    lease_expired_at=base_time,
                    created_at=base_time + timedelta(minutes=1),
                ),
                WorkflowRunRecoveryEvent(
                    run_id=second_run.id,
                    outcome=RunRecoveryOutcome.failed,
                    expired_lease_owner="worker-a",
                    lease_expired_at=base_time + timedelta(minutes=1),
                    created_at=base_time + timedelta(minutes=2),
                ),
                WorkflowRunRecoveryEvent(
                    run_id=foreign_run.id,
                    outcome=RunRecoveryOutcome.requeued,
                    expired_lease_owner="worker-a",
                    lease_expired_at=base_time,
                    created_at=base_time + timedelta(minutes=1),
                ),
            ]
        )
        await session.commit()

    summary_url = f"/v1/workflows/{workflow['id']}/recovery-events/summary"
    complete = await client.get(summary_url)
    bounded = await client.get(
        summary_url,
        params={
            "created_from": "2026-11-29T01:01:00+01:00",
            "created_before": "2026-11-29T00:03:00Z",
        },
    )
    owner = await client.get(
        summary_url,
        params={"expired_lease_owner": "worker-a"},
    )
    bounded_owner = await client.get(
        summary_url,
        params={
            "expired_lease_owner": "worker-a",
            "created_from": "2026-11-29T00:01:00Z",
            "created_before": "2026-11-29T00:03:00Z",
        },
    )
    lease_bounded = await client.get(
        summary_url,
        params={
            "lease_expired_from": "2026-11-29T01:00:00+01:00",
            "lease_expired_before": "2026-11-29T00:02:00Z",
        },
    )
    lease_bounded_owner = await client.get(
        summary_url,
        params={
            "expired_lease_owner": "worker-a",
            "created_from": "2026-11-29T00:01:00Z",
            "created_before": "2026-11-29T00:03:00Z",
            "lease_expired_from": "2026-11-29T00:00:00Z",
            "lease_expired_before": "2026-11-29T00:02:00Z",
        },
    )
    empty_lease_window = await client.get(
        summary_url,
        params={"lease_expired_from": "2026-11-29T00:10:00Z"},
    )
    wrong_case = await client.get(
        summary_url,
        params={"expired_lease_owner": "Worker-A"},
    )
    empty = await client.get(f"/v1/workflows/{empty_workflow['id']}/recovery-events/summary")
    missing = await client.get("/v1/workflows/not-found/recovery-events/summary")
    reversed_range = await client.get(
        summary_url,
        params={
            "created_from": "2026-11-29T00:03:00Z",
            "created_before": "2026-11-29T00:01:00Z",
        },
    )
    naive_bound = await client.get(
        summary_url,
        params={"created_from": "2026-11-29T00:01:00"},
    )
    reversed_lease_range = await client.get(
        summary_url,
        params={
            "lease_expired_from": "2026-11-29T00:02:00Z",
            "lease_expired_before": "2026-11-29T00:01:00Z",
        },
    )
    naive_lease_bound = await client.get(
        summary_url,
        params={"lease_expired_from": "2026-11-29T00:01:00"},
    )

    assert complete.json() == {
        "workflow_id": workflow["id"],
        "total": 3,
        "counts": {"requeued": 1, "failed": 2},
    }
    assert bounded.json() == {
        "workflow_id": workflow["id"],
        "total": 2,
        "counts": {"requeued": 0, "failed": 2},
    }
    assert owner.json() == {
        "workflow_id": workflow["id"],
        "total": 2,
        "counts": {"requeued": 1, "failed": 1},
    }
    assert bounded_owner.json() == {
        "workflow_id": workflow["id"],
        "total": 1,
        "counts": {"requeued": 0, "failed": 1},
    }
    assert lease_bounded.json() == {
        "workflow_id": workflow["id"],
        "total": 2,
        "counts": {"requeued": 0, "failed": 2},
    }
    assert lease_bounded_owner.json() == {
        "workflow_id": workflow["id"],
        "total": 1,
        "counts": {"requeued": 0, "failed": 1},
    }
    assert empty_lease_window.json() == {
        "workflow_id": workflow["id"],
        "total": 0,
        "counts": {"requeued": 0, "failed": 0},
    }
    assert wrong_case.json() == {
        "workflow_id": workflow["id"],
        "total": 0,
        "counts": {"requeued": 0, "failed": 0},
    }
    assert empty.json() == {
        "workflow_id": empty_workflow["id"],
        "total": 0,
        "counts": {"requeued": 0, "failed": 0},
    }
    assert missing.status_code == 404
    assert missing.json() == {"detail": "Workflow not found"}
    assert reversed_range.status_code == 422
    assert reversed_range.json() == {
        "detail": {
            "code": "invalid_workflow_recovery_event_time_range",
            "reason": "created_from_must_precede_created_before",
        }
    }
    assert naive_bound.status_code == 422
    assert naive_bound.json() == {
        "detail": {
            "code": "invalid_workflow_recovery_event_time_range",
            "reason": "timezone_required",
            "field": "created_from",
        }
    }
    assert reversed_lease_range.status_code == 422
    assert reversed_lease_range.json() == {
        "detail": {
            "code": "invalid_workflow_recovery_event_lease_expiry_range",
            "reason": "lease_expired_from_must_precede_lease_expired_before",
        }
    }
    assert naive_lease_bound.status_code == 422
    assert naive_lease_bound.json() == {
        "detail": {
            "code": "invalid_workflow_recovery_event_lease_expiry_range",
            "reason": "timezone_required",
            "field": "lease_expired_from",
        }
    }
    assert (await client.get(summary_url, params={"expired_lease_owner": ""})).status_code == 422
    assert (
        await client.get(summary_url, params={"expired_lease_owner": "w" * 256})
    ).status_code == 422


async def test_summarize_workflow_runs_filters_creation_time_range(
    client: AsyncClient,
) -> None:
    workflow = await create_workflow(client)
    observed_at = datetime(2026, 1, 1, tzinfo=UTC)
    async with TestSession() as session:
        runs = [
            WorkflowRun(workflow_id=workflow["id"], status=RunStatus.pending),
            WorkflowRun(workflow_id=workflow["id"], status=RunStatus.running),
            WorkflowRun(workflow_id=workflow["id"], status=RunStatus.completed),
            WorkflowRun(workflow_id=workflow["id"], status=RunStatus.failed),
        ]
        for index, run in enumerate(runs):
            run.created_at = observed_at + timedelta(hours=index)
        session.add_all(runs)
        await session.commit()

    response = await client.get(
        f"/v1/workflows/{workflow['id']}/runs/summary",
        params={
            "created_from": (observed_at + timedelta(hours=1)).isoformat(),
            "created_before": (observed_at + timedelta(hours=3)).isoformat(),
        },
    )

    assert response.status_code == 200
    assert response.json() == {
        "workflow_id": workflow["id"],
        "total": 2,
        "counts": {
            "pending": 0,
            "running": 1,
            "waiting": 0,
            "completed": 1,
            "failed": 0,
        },
    }


async def test_summarize_workflow_runs_rejects_invalid_creation_time_ranges(
    client: AsyncClient,
) -> None:
    workflow = await create_workflow(client)
    summary_url = f"/v1/workflows/{workflow['id']}/runs/summary"
    reversed_range = await client.get(
        summary_url,
        params={
            "created_from": "2026-01-02T00:00:00Z",
            "created_before": "2026-01-01T00:00:00Z",
        },
    )
    naive_bound = await client.get(
        summary_url,
        params={"created_from": "2026-01-01T00:00:00"},
    )

    assert reversed_range.status_code == 422
    assert reversed_range.json() == {
        "detail": {
            "code": "invalid_run_time_range",
            "reason": "created_from_must_precede_created_before",
        }
    }
    assert naive_bound.status_code == 422
    assert naive_bound.json() == {
        "detail": {
            "code": "invalid_run_time_range",
            "reason": "timezone_required",
            "field": "created_from",
        }
    }


async def test_summarize_workflow_runs_filters_completion_time_range(
    client: AsyncClient,
) -> None:
    workflow = await create_workflow(client)
    observed_at = datetime(2026, 1, 1, tzinfo=UTC)
    async with TestSession() as session:
        runs = [
            WorkflowRun(
                workflow_id=workflow["id"],
                status=RunStatus.completed,
                created_at=observed_at,
                completed_at=observed_at + timedelta(hours=1),
            ),
            WorkflowRun(
                workflow_id=workflow["id"],
                status=RunStatus.failed,
                created_at=observed_at + timedelta(hours=1),
                completed_at=observed_at + timedelta(hours=2),
            ),
            WorkflowRun(
                workflow_id=workflow["id"],
                status=RunStatus.completed,
                created_at=observed_at + timedelta(hours=4),
                completed_at=observed_at + timedelta(hours=2, minutes=30),
            ),
            WorkflowRun(
                workflow_id=workflow["id"],
                status=RunStatus.failed,
                created_at=observed_at + timedelta(hours=2),
                completed_at=observed_at + timedelta(hours=3),
            ),
            WorkflowRun(
                workflow_id=workflow["id"],
                status=RunStatus.pending,
                created_at=observed_at + timedelta(hours=1),
            ),
        ]
        session.add_all(runs)
        await session.commit()

    summary_url = f"/v1/workflows/{workflow['id']}/runs/summary"
    completion_bounds = {
        "completed_from": (observed_at + timedelta(hours=1)).isoformat(),
        "completed_before": (observed_at + timedelta(hours=3)).isoformat(),
    }
    response = await client.get(summary_url, params=completion_bounds)
    combined_response = await client.get(
        summary_url,
        params={
            **completion_bounds,
            "created_before": (observed_at + timedelta(hours=3)).isoformat(),
        },
    )

    assert response.status_code == 200
    assert response.json() == {
        "workflow_id": workflow["id"],
        "total": 3,
        "counts": {
            "pending": 0,
            "running": 0,
            "waiting": 0,
            "completed": 2,
            "failed": 1,
        },
    }
    assert combined_response.status_code == 200
    assert combined_response.json() == {
        "workflow_id": workflow["id"],
        "total": 2,
        "counts": {
            "pending": 0,
            "running": 0,
            "waiting": 0,
            "completed": 1,
            "failed": 1,
        },
    }


async def test_summarize_workflow_runs_rejects_invalid_completion_time_ranges(
    client: AsyncClient,
) -> None:
    workflow = await create_workflow(client)
    summary_url = f"/v1/workflows/{workflow['id']}/runs/summary"
    reversed_range = await client.get(
        summary_url,
        params={
            "completed_from": "2026-01-02T00:00:00Z",
            "completed_before": "2026-01-01T00:00:00Z",
        },
    )
    naive_bound = await client.get(
        summary_url,
        params={"completed_before": "2026-01-01T00:00:00"},
    )

    assert reversed_range.status_code == 422
    assert reversed_range.json() == {
        "detail": {
            "code": "invalid_run_time_range",
            "reason": "completed_from_must_precede_completed_before",
        }
    }
    assert naive_bound.status_code == 422
    assert naive_bound.json() == {
        "detail": {
            "code": "invalid_run_time_range",
            "reason": "timezone_required",
            "field": "completed_before",
        }
    }


async def test_list_workflow_runs_uses_stable_cursor_pagination(client: AsyncClient) -> None:
    workflow = await create_workflow(client)
    run_url = f"/v1/workflows/{workflow['id']}/runs"
    run_ids: list[str] = []
    for index in range(3):
        headers = {"Idempotency-Key": f"run-{index}"}
        if index > 0:
            headers["Prefer"] = "respond-async"
        response = await client.post(
            run_url,
            json={"inputs": {"index": index, "topic": f"run {index}"}},
            headers=headers,
        )
        assert response.status_code == (201 if index == 0 else 202)
        run_ids.append(response.json()["id"])

    observed_at = datetime.now(UTC)
    async with TestSession() as session:
        for index, run_id in enumerate(run_ids):
            run = await session.get(WorkflowRun, run_id)
            assert run is not None
            run.created_at = observed_at - timedelta(seconds=3 - index)
        await session.commit()

    first_page = await client.get(run_url, params={"limit": 2})
    assert first_page.status_code == 200
    assert [item["id"] for item in first_page.json()["items"]] == [run_ids[2], run_ids[1]]
    assert first_page.json()["next_cursor"] == run_ids[1]
    assert all(item["steps"] == [] for item in first_page.json()["items"])

    newer_run = await client.post(
        run_url,
        json={"inputs": {"index": 3}},
        headers={"Prefer": "respond-async", "Idempotency-Key": "run-3"},
    )
    assert newer_run.status_code == 202

    second_page = await client.get(
        run_url,
        params={"limit": 2, "cursor": first_page.json()["next_cursor"]},
    )
    assert second_page.status_code == 200
    assert [item["id"] for item in second_page.json()["items"]] == [run_ids[0]]
    assert [step["step_key"] for step in second_page.json()["items"][0]["steps"]] == [
        "draft",
        "publish",
    ]
    assert second_page.json()["next_cursor"] is None


async def test_list_workflow_runs_supports_ascending_order_with_cursor(
    client: AsyncClient,
) -> None:
    workflow = await create_workflow(client)
    run_url = f"/v1/workflows/{workflow['id']}/runs"
    base_time = datetime(2026, 1, 2, tzinfo=UTC)
    run_ids = [f"00000000-0000-0000-0000-0000000002{index:02d}" for index in range(1, 5)]
    async with TestSession() as session:
        session.add_all(
            [
                WorkflowRun(
                    id=run_id,
                    workflow_id=workflow["id"],
                    inputs={"index": index},
                    created_at=base_time + timedelta(minutes=max(index - 2, 0)),
                )
                for index, run_id in enumerate(run_ids)
            ]
        )
        await session.commit()

    default_order = await client.get(run_url, params={"limit": 10})
    first_page = await client.get(run_url, params={"order": "asc", "limit": 2})
    second_page = await client.get(
        run_url,
        params={
            "order": "asc",
            "limit": 2,
            "cursor": first_page.json()["next_cursor"],
        },
    )
    invalid_order = await client.get(run_url, params={"order": "oldest"})

    assert default_order.status_code == 200
    assert first_page.status_code == 200
    assert second_page.status_code == 200
    assert [item["id"] for item in default_order.json()["items"]] == list(reversed(run_ids))
    assert [item["id"] for item in first_page.json()["items"]] == run_ids[:2]
    assert first_page.json()["next_cursor"] == run_ids[1]
    assert [item["id"] for item in second_page.json()["items"]] == run_ids[2:]
    assert second_page.json()["next_cursor"] is None
    assert invalid_order.status_code == 422

    async with TestSession() as session:
        direct_page = await list_workflow_runs(
            str(workflow["id"]),
            session,
            limit=2,
            cursor=run_ids[1],
            order="asc",
        )

    assert [item.id for item in direct_page.items] == run_ids[2:]
    assert direct_page.next_cursor is None


async def test_list_workflow_runs_rejects_foreign_cursor(client: AsyncClient) -> None:
    first_workflow = await create_workflow(client)
    second_workflow = await create_workflow(client)
    second_run = await client.post(
        f"/v1/workflows/{second_workflow['id']}/runs",
        json={"inputs": {}},
        headers={"Prefer": "respond-async"},
    )

    response = await client.get(
        f"/v1/workflows/{first_workflow['id']}/runs",
        params={"cursor": second_run.json()["id"]},
    )

    assert response.status_code == 422
    assert response.json() == {"detail": {"code": "invalid_run_cursor"}}

    oversized_page = await client.get(
        f"/v1/workflows/{first_workflow['id']}/runs",
        params={"limit": 101},
    )
    assert oversized_page.status_code == 422


async def test_list_workflow_runs_rejects_missing_workflow(client: AsyncClient) -> None:
    response = await client.get("/v1/workflows/not-found/runs")

    assert response.status_code == 404
    assert response.json() == {"detail": "Workflow not found"}


async def test_list_workflow_runs_filters_by_idempotency_key(client: AsyncClient) -> None:
    first_workflow = await create_workflow(client)
    second_workflow = await create_workflow(client)
    first_url = f"/v1/workflows/{first_workflow['id']}/runs"
    second_url = f"/v1/workflows/{second_workflow['id']}/runs"
    matching = await client.post(
        first_url,
        json={"inputs": {"topic": "matching"}},
        headers={"Idempotency-Key": "request-lookup"},
    )
    other = await client.post(
        first_url,
        json={"inputs": {"topic": "other"}},
        headers={"Idempotency-Key": "another-request"},
    )
    same_key_other_workflow = await client.post(
        second_url,
        json={"inputs": {"topic": "other workflow"}},
        headers={"Idempotency-Key": "request-lookup"},
    )
    assert matching.status_code == 201
    assert other.status_code == 201
    assert same_key_other_workflow.status_code == 201

    response = await client.get(first_url, params={"idempotency_key": "request-lookup"})
    assert response.status_code == 200
    assert [item["id"] for item in response.json()["items"]] == [matching.json()["id"]]
    assert [step["step_key"] for step in response.json()["items"][0]["steps"]] == [
        "draft",
        "publish",
    ]
    assert response.json()["next_cursor"] is None

    missing = await client.get(first_url, params={"idempotency_key": "missing-request"})
    assert missing.status_code == 200
    assert missing.json() == {"items": [], "next_cursor": None}

    oversized = await client.get(first_url, params={"idempotency_key": "x" * 256})
    assert oversized.status_code == 422


async def test_workflow_run_history_filters_idempotency_key_presence(
    client: AsyncClient,
) -> None:
    workflow = await create_workflow(client)
    run_url = f"/v1/workflows/{workflow['id']}/runs"
    summary_url = f"{run_url}/summary"
    base_time = datetime(2026, 1, 2, tzinfo=UTC)
    run_ids = [f"00000000-0000-0000-0000-0000000003{index:02d}" for index in range(1, 5)]
    async with TestSession() as session:
        session.add_all(
            [
                WorkflowRun(
                    id=run_ids[0],
                    workflow_id=workflow["id"],
                    idempotency_key="request-a",
                    status=RunStatus.pending,
                    created_at=base_time,
                ),
                WorkflowRun(
                    id=run_ids[1],
                    workflow_id=workflow["id"],
                    status=RunStatus.pending,
                    created_at=base_time + timedelta(minutes=1),
                ),
                WorkflowRun(
                    id=run_ids[2],
                    workflow_id=workflow["id"],
                    idempotency_key="request-b",
                    status=RunStatus.completed,
                    created_at=base_time + timedelta(minutes=2),
                ),
                WorkflowRun(
                    id=run_ids[3],
                    workflow_id=workflow["id"],
                    status=RunStatus.failed,
                    created_at=base_time + timedelta(minutes=3),
                ),
            ]
        )
        await session.commit()

    first = await client.get(
        run_url,
        params={"has_idempotency_key": "true", "order": "asc", "limit": 1},
    )
    second = await client.get(
        run_url,
        params={
            "has_idempotency_key": "true",
            "order": "asc",
            "limit": 1,
            "cursor": first.json()["next_cursor"],
        },
    )
    pending_without_key = await client.get(
        run_url,
        params={"has_idempotency_key": "false", "status": "pending"},
    )
    contradictory = await client.get(
        run_url,
        params={"idempotency_key": "request-a", "has_idempotency_key": "false"},
    )
    keyed_summary = await client.get(summary_url, params={"has_idempotency_key": "true"})
    unkeyed_summary = await client.get(summary_url, params={"has_idempotency_key": "false"})
    invalid = await client.get(run_url, params={"has_idempotency_key": "unknown"})

    assert [item["id"] for item in first.json()["items"]] == [run_ids[0]]
    assert first.json()["next_cursor"] == run_ids[0]
    assert [item["id"] for item in second.json()["items"]] == [run_ids[2]]
    assert second.json()["next_cursor"] is None
    assert [item["id"] for item in pending_without_key.json()["items"]] == [run_ids[1]]
    assert contradictory.json() == {"items": [], "next_cursor": None}
    assert keyed_summary.json() == {
        "workflow_id": workflow["id"],
        "total": 2,
        "counts": {
            "pending": 1,
            "running": 0,
            "waiting": 0,
            "completed": 1,
            "failed": 0,
        },
    }
    assert unkeyed_summary.json() == {
        "workflow_id": workflow["id"],
        "total": 2,
        "counts": {
            "pending": 1,
            "running": 0,
            "waiting": 0,
            "completed": 0,
            "failed": 1,
        },
    }
    assert invalid.status_code == 422

    async with TestSession() as session:
        direct_keyed = await list_workflow_runs(
            str(workflow["id"]),
            session,
            has_idempotency_key=True,
            order="asc",
        )
        direct_unkeyed = await list_workflow_runs(
            str(workflow["id"]),
            session,
            has_idempotency_key=False,
            order="asc",
        )
        direct_keyed_summary = await summarize_workflow_runs(
            str(workflow["id"]),
            session,
            has_idempotency_key=True,
        )
        direct_unkeyed_summary = await summarize_workflow_runs(
            str(workflow["id"]),
            session,
            has_idempotency_key=False,
        )

    assert [item.id for item in direct_keyed.items] == [run_ids[0], run_ids[2]]
    assert [item.id for item in direct_unkeyed.items] == [run_ids[1], run_ids[3]]
    assert direct_keyed_summary.total == 2
    assert direct_unkeyed_summary.total == 2


async def test_list_workflow_runs_filters_status_with_cursor_pagination(
    client: AsyncClient,
) -> None:
    workflow = await create_workflow(client)
    run_url = f"/v1/workflows/{workflow['id']}/runs"
    completed = await client.post(
        run_url,
        json={"inputs": {"topic": "completed"}},
        headers={"Idempotency-Key": "completed"},
    )
    pending_runs = [
        await client.post(
            run_url,
            json={"inputs": {"topic": f"pending {index}"}},
            headers={"Prefer": "respond-async", "Idempotency-Key": f"pending-{index}"},
        )
        for index in range(2)
    ]
    assert completed.status_code == 201
    assert all(response.status_code == 202 for response in pending_runs)

    observed_at = datetime.now(UTC)
    ordered_ids = [completed.json()["id"], *(response.json()["id"] for response in pending_runs)]
    async with TestSession() as session:
        for index, run_id in enumerate(ordered_ids):
            run = await session.get(WorkflowRun, run_id)
            assert run is not None
            run.created_at = observed_at - timedelta(seconds=3 - index)
        await session.commit()

    completed_page = await client.get(run_url, params={"status": "completed"})
    assert completed_page.status_code == 200
    assert [item["id"] for item in completed_page.json()["items"]] == [ordered_ids[0]]

    first_pending_page = await client.get(
        run_url,
        params={"status": "pending", "limit": 1},
    )
    assert first_pending_page.status_code == 200
    assert [item["id"] for item in first_pending_page.json()["items"]] == [ordered_ids[2]]
    assert first_pending_page.json()["next_cursor"] == ordered_ids[2]

    async with TestSession() as session:
        cursor_run = await session.get(WorkflowRun, ordered_ids[2])
        assert cursor_run is not None
        cursor_run.status = RunStatus.running
        await session.commit()

    second_pending_page = await client.get(
        run_url,
        params={
            "status": "pending",
            "limit": 1,
            "cursor": first_pending_page.json()["next_cursor"],
        },
    )
    assert second_pending_page.status_code == 200
    assert [item["id"] for item in second_pending_page.json()["items"]] == [ordered_ids[1]]
    assert second_pending_page.json()["next_cursor"] is None

    invalid_status = await client.get(run_url, params={"status": "unknown"})
    assert invalid_status.status_code == 422


async def test_list_workflow_runs_filters_multiple_statuses_with_cursor_pagination(
    client: AsyncClient,
) -> None:
    workflow = await create_workflow(client)
    run_url = f"/v1/workflows/{workflow['id']}/runs"
    run_ids: list[str] = []
    for index in range(4):
        response = await client.post(
            run_url,
            json={"inputs": {"index": index}},
            headers={"Prefer": "respond-async", "Idempotency-Key": f"multi-status-{index}"},
        )
        assert response.status_code == 202
        run_ids.append(response.json()["id"])

    observed_at = datetime.now(UTC)
    statuses = [
        RunStatus.completed,
        RunStatus.pending,
        RunStatus.running,
        RunStatus.waiting,
    ]
    async with TestSession() as session:
        for index, (run_id, run_status) in enumerate(zip(run_ids, statuses, strict=True)):
            run = await session.get(WorkflowRun, run_id)
            assert run is not None
            run.status = run_status
            run.created_at = observed_at + timedelta(seconds=index)
        await session.commit()

    first_page = await client.get(
        run_url,
        params=[("status", "pending"), ("status", "waiting"), ("limit", "1")],
    )
    assert first_page.status_code == 200
    assert [item["id"] for item in first_page.json()["items"]] == [run_ids[3]]
    assert first_page.json()["next_cursor"] == run_ids[3]

    second_page = await client.get(
        run_url,
        params=[
            ("status", "pending"),
            ("status", "waiting"),
            ("limit", "1"),
            ("cursor", first_page.json()["next_cursor"]),
        ],
    )
    assert second_page.status_code == 200
    assert [item["id"] for item in second_page.json()["items"]] == [run_ids[1]]
    assert second_page.json()["next_cursor"] is None


async def test_list_workflow_runs_filters_creation_time_range(client: AsyncClient) -> None:
    workflow = await create_workflow(client)
    run_url = f"/v1/workflows/{workflow['id']}/runs"
    run_ids: list[str] = []
    for index in range(4):
        response = await client.post(
            run_url,
            json={"inputs": {"index": index}},
            headers={"Prefer": "respond-async", "Idempotency-Key": f"time-{index}"},
        )
        assert response.status_code == 202
        run_ids.append(response.json()["id"])

    observed_at = datetime(2026, 1, 1, tzinfo=UTC)
    async with TestSession() as session:
        for index, run_id in enumerate(run_ids):
            run = await session.get(WorkflowRun, run_id)
            assert run is not None
            run.created_at = observed_at + timedelta(hours=index)
        await session.commit()

    bounds = {
        "created_from": (observed_at + timedelta(hours=1)).isoformat(),
        "created_before": (observed_at + timedelta(hours=3)).isoformat(),
        "limit": 1,
    }
    first_page = await client.get(run_url, params=bounds)
    assert first_page.status_code == 200
    assert [item["id"] for item in first_page.json()["items"]] == [run_ids[2]]
    assert first_page.json()["next_cursor"] == run_ids[2]

    second_page = await client.get(
        run_url,
        params={**bounds, "cursor": first_page.json()["next_cursor"]},
    )
    assert second_page.status_code == 200
    assert [item["id"] for item in second_page.json()["items"]] == [run_ids[1]]
    assert second_page.json()["next_cursor"] is None


async def test_list_workflow_runs_rejects_invalid_time_ranges(client: AsyncClient) -> None:
    workflow = await create_workflow(client)
    run_url = f"/v1/workflows/{workflow['id']}/runs"
    reversed_range = await client.get(
        run_url,
        params={
            "created_from": "2026-01-02T00:00:00Z",
            "created_before": "2026-01-01T00:00:00Z",
        },
    )
    naive_bound = await client.get(
        run_url,
        params={"created_from": "2026-01-01T00:00:00"},
    )

    assert reversed_range.status_code == 422
    assert reversed_range.json() == {
        "detail": {
            "code": "invalid_run_time_range",
            "reason": "created_from_must_precede_created_before",
        }
    }
    assert naive_bound.status_code == 422
    assert naive_bound.json() == {
        "detail": {
            "code": "invalid_run_time_range",
            "reason": "timezone_required",
            "field": "created_from",
        }
    }


async def test_list_workflow_runs_filters_completion_time_range(client: AsyncClient) -> None:
    workflow = await create_workflow(client)
    run_url = f"/v1/workflows/{workflow['id']}/runs"
    completed_ids: list[str] = []
    for index in range(4):
        response = await client.post(
            run_url,
            json={"inputs": {"index": index, "topic": f"completed {index}"}},
            headers={"Idempotency-Key": f"completed-time-{index}"},
        )
        assert response.status_code == 201
        completed_ids.append(response.json()["id"])
    pending = await client.post(
        run_url,
        json={"inputs": {"index": 4}},
        headers={"Prefer": "respond-async", "Idempotency-Key": "completed-time-pending"},
    )
    assert pending.status_code == 202

    observed_at = datetime(2026, 1, 1, tzinfo=UTC)
    async with TestSession() as session:
        for index, run_id in enumerate(completed_ids):
            run = await session.get(WorkflowRun, run_id)
            assert run is not None
            run.created_at = observed_at + timedelta(minutes=index)
            run.completed_at = observed_at + timedelta(hours=index)
        pending_run = await session.get(WorkflowRun, pending.json()["id"])
        assert pending_run is not None
        pending_run.created_at = observed_at + timedelta(minutes=4)
        await session.commit()

    bounds = {
        "completed_from": (observed_at + timedelta(hours=1)).isoformat(),
        "completed_before": (observed_at + timedelta(hours=3)).isoformat(),
        "limit": 1,
    }
    first_page = await client.get(run_url, params=bounds)
    assert first_page.status_code == 200
    assert [item["id"] for item in first_page.json()["items"]] == [completed_ids[2]]
    assert first_page.json()["next_cursor"] == completed_ids[2]

    second_page = await client.get(
        run_url,
        params={**bounds, "cursor": first_page.json()["next_cursor"]},
    )
    assert second_page.status_code == 200
    assert [item["id"] for item in second_page.json()["items"]] == [completed_ids[1]]
    assert second_page.json()["next_cursor"] is None


async def test_list_workflow_runs_rejects_invalid_completion_time_ranges(
    client: AsyncClient,
) -> None:
    workflow = await create_workflow(client)
    run_url = f"/v1/workflows/{workflow['id']}/runs"
    reversed_range = await client.get(
        run_url,
        params={
            "completed_from": "2026-01-02T00:00:00Z",
            "completed_before": "2026-01-01T00:00:00Z",
        },
    )
    naive_bound = await client.get(
        run_url,
        params={"completed_before": "2026-01-01T00:00:00"},
    )

    assert reversed_range.status_code == 422
    assert reversed_range.json() == {
        "detail": {
            "code": "invalid_run_time_range",
            "reason": "completed_from_must_precede_completed_before",
        }
    }
    assert naive_bound.status_code == 422
    assert naive_bound.json() == {
        "detail": {
            "code": "invalid_run_time_range",
            "reason": "timezone_required",
            "field": "completed_before",
        }
    }


async def test_execute_workflow_and_record_metrics(client: AsyncClient) -> None:
    workflow = await create_workflow(client)
    response = await client.post(
        f"/v1/workflows/{workflow['id']}/runs",
        json={"inputs": {"topic": "idempotency"}},
        headers={"Idempotency-Key": "request-123"},
    )
    assert response.status_code == 201
    run = response.json()
    assert run["status"] == "completed"
    assert run["output"].endswith("EXPLAIN IDEMPOTENCY")
    assert [step["status"] for step in run["steps"]] == ["completed", "completed"]
    assert run["steps"][0]["prompt_tokens"] > 0
    assert run["steps"][0]["provider"] == "fake"
    assert run["steps"][0]["latency_ms"] >= 0

    fetched = await client.get(f"/v1/runs/{run['id']}")
    assert fetched.status_code == 200
    assert fetched.json()["output"] == run["output"]

    metrics = (await client.get("/v1/metrics")).text
    assert (
        'agent_runtime_workflow_executions_total{mode="synchronous",status="completed"}' in metrics
    )
    assert (
        "agent_runtime_workflow_execution_duration_seconds_count{"
        'mode="synchronous",status="completed"}' in metrics
    )
    assert 'agent_runtime_workflow_step_attempts_total{result="success",step_type="llm"}' in metrics
    assert (
        'agent_runtime_workflow_step_attempts_total{result="success",step_type="tool"}' in metrics
    )
    assert run["id"] not in metrics


async def test_approval_pauses_and_resumes_without_replaying_completed_steps(
    client: AsyncClient,
) -> None:
    workflow = await create_approval_workflow(client)
    created = await client.post(
        f"/v1/workflows/{workflow['id']}/runs",
        json={"inputs": {"message": "ship it"}},
    )

    assert created.status_code == 201
    waiting = created.json()
    assert waiting["status"] == RunStatus.waiting
    assert waiting["completed_at"] is None
    assert waiting["output"] is None
    assert waiting["lease_owner"] is None
    assert [(step["step_key"], step["status"]) for step in waiting["steps"]] == [
        ("prepare", "completed"),
        ("review", "waiting"),
    ]
    assert waiting["steps"][1]["input"] == {
        "candidate": "ship it",
        "operation_key": f"{waiting['id']}:review",
    }

    approved = await client.post(
        f"/v1/runs/{waiting['id']}/approval",
        json={"decision": "approve", "comment": "Reviewed by release manager"},
    )

    assert approved.status_code == 200
    completed = approved.json()
    assert completed["status"] == RunStatus.completed
    assert completed["output"] == "SHIP IT"
    assert [step["step_key"] for step in completed["steps"]] == [
        "prepare",
        "review",
        "publish",
    ]
    assert completed["steps"][1]["attempts"] == 0
    assert completed["steps"][1]["output"] == {
        "decision": "approve",
        "comment": "Reviewed by release manager",
    }

    repeated = await client.post(
        f"/v1/runs/{waiting['id']}/approval",
        json={"decision": "approve"},
    )
    assert repeated.status_code == 409


async def test_rejected_approval_fails_run_without_executing_later_steps(
    client: AsyncClient,
) -> None:
    workflow = await create_approval_workflow(client)
    created = await client.post(
        f"/v1/workflows/{workflow['id']}/runs",
        json={"inputs": {"message": "do not ship"}},
    )
    run_id = created.json()["id"]

    rejected = await client.post(
        f"/v1/runs/{run_id}/approval",
        json={"decision": "reject", "comment": "Needs security review"},
        headers={"Prefer": "respond-async"},
    )

    assert rejected.status_code == 200
    run = rejected.json()
    assert run["status"] == RunStatus.failed
    assert run["error"] == "HumanApprovalRejected: approval was rejected"
    assert [step["step_key"] for step in run["steps"]] == ["prepare", "review"]
    assert run["steps"][1]["status"] == RunStatus.failed
    assert run["steps"][1]["output"] == {
        "decision": "reject",
        "comment": "Needs security review",
    }


async def test_worker_releases_lease_and_resumes_approved_run(
    client: AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    enqueue_context = {"traceparent": "00-11111111111111111111111111111111-2222222222222222-01"}
    continuation_context = {
        "traceparent": "00-33333333333333333333333333333333-4444444444444444-01"
    }
    current_context = enqueue_context
    monkeypatch.setattr("app.api.capture_trace_context", lambda: current_context)
    workflow = await create_approval_workflow(client)
    created = await client.post(
        f"/v1/workflows/{workflow['id']}/runs",
        json={"inputs": {"message": "queued"}},
        headers={"Prefer": "respond-async"},
    )

    async with TestSession() as session:
        queued = await session.get(WorkflowRun, created.json()["id"])
        assert queued is not None
        assert queued.trace_context == enqueue_context

    assert await run_worker_once(
        TestSession,
        Settings(app_env="test", worker_id="approval-worker"),
    )
    fetched = await client.get(f"/v1/runs/{created.json()['id']}")
    run = fetched.json()
    assert "trace_context" not in run
    assert run["status"] == RunStatus.waiting
    assert run["lease_owner"] is None
    assert run["lease_expires_at"] is None
    assert [step["status"] for step in run["steps"]] == ["completed", "waiting"]

    current_context = continuation_context
    approved = await client.post(
        f"/v1/runs/{run['id']}/approval",
        json={"decision": "approve", "comment": "Queue the continuation"},
        headers={"Prefer": "Respond-Async"},
    )
    assert approved.status_code == 202
    assert approved.json()["status"] == RunStatus.pending
    assert "trace_context" not in approved.json()
    assert [step["status"] for step in approved.json()["steps"]] == [
        "completed",
        "completed",
    ]

    async with TestSession() as session:
        persisted = await session.get(WorkflowRun, run["id"])
        assert persisted is not None
        assert persisted.trace_context == continuation_context

    assert await run_worker_once(
        TestSession,
        Settings(app_env="test", worker_id="resume-worker"),
    )
    completed = await client.get(f"/v1/runs/{run['id']}")
    resumed = completed.json()
    assert resumed["status"] == RunStatus.completed
    assert resumed["output"] == "QUEUED"
    assert resumed["lease_owner"] is None
    assert [step["step_key"] for step in resumed["steps"]] == [
        "prepare",
        "review",
        "publish",
    ]


async def test_idempotency_returns_original_run(client: AsyncClient) -> None:
    workflow = await create_workflow(client)
    url = f"/v1/workflows/{workflow['id']}/runs"
    headers = {"Idempotency-Key": "same-request"}
    first = await client.post(url, json={"inputs": {"topic": "one"}}, headers=headers)
    second = await client.post(url, json={"inputs": {"topic": "two"}}, headers=headers)
    assert second.status_code == 201
    assert second.json()["id"] == first.json()["id"]
    assert second.json()["inputs"] == {"topic": "one"}


async def test_deferred_run_is_executed_by_worker(client: AsyncClient) -> None:
    workflow = await create_workflow(client)
    created = await client.post(
        f"/v1/workflows/{workflow['id']}/runs",
        json={"inputs": {"topic": "workers"}},
        headers={"Prefer": "respond-async"},
    )

    assert created.status_code == 202
    assert created.json()["status"] == RunStatus.pending
    assert created.json()["steps"] == []
    assert created.json()["lease_owner"] is None

    processed = await run_worker_once(
        TestSession,
        Settings(app_env="test", worker_id="test-worker", worker_metrics_port=9091),
    )

    assert processed is True
    fetched = await client.get(f"/v1/runs/{created.json()['id']}")
    assert fetched.json()["status"] == RunStatus.completed
    assert fetched.json()["output"].endswith("EXPLAIN WORKERS")
    assert fetched.json()["lease_owner"] is None
    assert fetched.json()["lease_expires_at"] is None
    assert fetched.json()["heartbeat_at"] is not None
    metrics = (await client.get("/v1/metrics")).text
    assert "agent_runtime_worker_claims_total" in metrics
    assert "agent_runtime_worker_active_runs 0.0" in metrics
    assert 'agent_runtime_workflow_executions_total{mode="worker",status="completed"}' in metrics


async def test_worker_claims_and_renews_its_lease(client: AsyncClient) -> None:
    workflow = await create_workflow(client)
    created = await client.post(
        f"/v1/workflows/{workflow['id']}/runs",
        json={"inputs": {}},
        headers={"Prefer": "respond-async"},
    )
    claimed_at = datetime(2026, 9, 24, tzinfo=UTC)

    async with TestSession() as session:
        claimed = await claim_next_run(
            session,
            "worker-a",
            60,
            now=claimed_at,
        )
        assert claimed is not None
        assert claimed.id == created.json()["id"]
        assert claimed.lease_owner == "worker-a"
        assert claimed.heartbeat_at == claimed_at
        assert claimed.lease_expires_at == claimed_at + timedelta(seconds=60)

    renewed_at = claimed_at + timedelta(seconds=15)
    async with TestSession() as session:
        assert not await renew_lease(session, claimed.id, "worker-b", 60, now=renewed_at)
        assert await renew_lease(session, claimed.id, "worker-a", 60, now=renewed_at)
        renewed = await session.get(type(claimed), claimed.id)
        assert renewed is not None
        assert renewed.heartbeat_at is not None
        assert renewed.lease_expires_at is not None
        assert renewed.heartbeat_at.replace(tzinfo=UTC) == renewed_at
        assert renewed.lease_expires_at.replace(tzinfo=UTC) == renewed_at + timedelta(seconds=60)
        assert not await renew_lease(
            session,
            claimed.id,
            "worker-a",
            60,
            now=renewed_at + timedelta(seconds=61),
        )


async def test_worker_fails_expired_run_without_replaying_steps(client: AsyncClient) -> None:
    workflow = await create_workflow(client)
    created = await client.post(
        f"/v1/workflows/{workflow['id']}/runs",
        json={"inputs": {"topic": "recovery"}},
        headers={"Prefer": "respond-async"},
    )
    recovered_at = datetime(2026, 9, 25, tzinfo=UTC)

    async with TestSession() as session:
        claimed = await claim_next_run(
            session,
            "dead-worker",
            60,
            now=recovered_at - timedelta(seconds=120),
        )
        assert claimed is not None
        step = StepRun(
            run_id=claimed.id,
            step_key="draft",
            position=0,
            step_type="llm",
            status=RunStatus.running,
        )
        session.add(step)
        await session.commit()

    async with TestSession() as session:
        assert await recover_expired_runs(session, 100, now=recovered_at) == 1
        recovered = await session.get(WorkflowRun, created.json()["id"])
        interrupted_step = await session.get(StepRun, step.id)
        assert recovered is not None
        assert interrupted_step is not None
        assert recovered.status == RunStatus.failed
        assert recovered.error == LEASE_EXPIRED_ERROR
        assert recovered.completed_at is not None
        assert recovered.lease_owner is None
        assert recovered.lease_expires_at is None
        assert interrupted_step.status == RunStatus.failed
        assert interrupted_step.error == LEASE_EXPIRED_ERROR
        assert interrupted_step.output is None
        with pytest.raises(WorkerLeaseLostError, match="no longer owns"):
            await assert_active_lease(
                session,
                recovered.id,
                "dead-worker",
                now=recovered_at,
            )
        assert await recover_expired_runs(session, 100, now=recovered_at) == 0

    events = await client.get(f"/v1/runs/{created.json()['id']}/recovery-events")
    missing = await client.get("/v1/runs/missing/recovery-events")

    assert events.status_code == 200
    assert len(events.json()) == 1
    assert events.json()[0]["run_id"] == created.json()["id"]
    assert events.json()[0]["outcome"] == "failed"
    assert events.json()[0]["expired_lease_owner"] == "dead-worker"
    assert events.json()[0]["lease_expired_at"] == "2026-09-24T23:59:00"
    assert events.json()[0]["created_at"] == "2026-09-25T00:00:00"
    assert missing.status_code == 404


async def test_worker_requeues_and_resumes_explicitly_replay_safe_step(
    client: AsyncClient,
) -> None:
    workflow_response = await client.post(
        "/v1/workflows",
        json={
            "name": "Recoverable publisher",
            "definition": {
                "steps": [
                    {
                        "key": "prepare",
                        "type": "tool",
                        "tool": "echo",
                        "input": "draft",
                    },
                    {
                        "key": "publish",
                        "type": "tool",
                        "tool": "echo",
                        "depends_on": ["prepare"],
                        "input": {
                            "message": "${steps.prepare.output}",
                            "operation_key": "${runtime.operation_key}",
                        },
                        "replay_safe": True,
                    },
                ]
            },
        },
    )
    assert workflow_response.status_code == 201
    workflow = workflow_response.json()
    created = await client.post(
        f"/v1/workflows/{workflow['id']}/runs",
        json={"inputs": {}},
        headers={"Prefer": "respond-async"},
    )
    assert created.status_code == 202
    run_id = created.json()["id"]
    recovered_at = datetime(2026, 10, 10, tzinfo=UTC)

    async with TestSession() as session:
        claimed = await claim_next_run(
            session,
            "dead-worker",
            60,
            now=recovered_at - timedelta(seconds=120),
        )
        assert claimed is not None
        completed_step = StepRun(
            run_id=claimed.id,
            step_key="prepare",
            position=0,
            step_type="tool",
            status=RunStatus.completed,
            attempts=1,
            input="draft",
            output="draft",
            completed_at=recovered_at - timedelta(seconds=121),
        )
        interrupted_step = StepRun(
            run_id=claimed.id,
            step_key="publish",
            position=1,
            step_type="tool",
            status=RunStatus.running,
            attempts=1,
            input={"message": "draft", "operation_key": f"{run_id}:publish"},
        )
        session.add(completed_step)
        session.add(interrupted_step)
        await session.commit()

    async with TestSession() as session:
        assert await recover_expired_runs(session, 100, now=recovered_at) == 1
        recovered = await session.get(WorkflowRun, run_id)
        step = await session.get(StepRun, interrupted_step.id)
        assert recovered is not None
        assert step is not None
        assert recovered.status == RunStatus.pending
        assert recovered.error is None
        assert recovered.completed_at is None
        assert recovered.lease_owner is None
        assert recovered.lease_expires_at is None
        assert step.status == RunStatus.pending
        assert step.attempts == 1
        assert step.error is None

    assert await run_worker_once(TestSession, Settings(app_env="test")) is True
    completed = (await client.get(f"/v1/runs/{run_id}")).json()
    assert completed["status"] == "completed"
    assert completed["output"] == {
        "message": "draft",
        "operation_key": f"{run_id}:publish",
    }
    assert len(completed["steps"]) == 2
    assert completed["steps"][0]["attempts"] == 1
    assert completed["steps"][1]["attempts"] == 2
    assert completed["steps"][1]["input"] == {
        "message": "draft",
        "operation_key": f"{run_id}:publish",
    }
    recovery_events = (await client.get(f"/v1/runs/{run_id}/recovery-events")).json()
    assert len(recovery_events) == 1
    assert recovery_events[0]["outcome"] == "requeued"
    assert recovery_events[0]["expired_lease_owner"] == "dead-worker"
    assert recovery_events[0]["created_at"] == "2026-10-10T00:00:00"


async def test_worker_requeues_expired_claim_before_any_step_started(
    client: AsyncClient,
) -> None:
    workflow = await create_workflow(client)
    created = await client.post(
        f"/v1/workflows/{workflow['id']}/runs",
        json={"inputs": {"topic": "recovery"}},
        headers={"Prefer": "respond-async"},
    )
    recovered_at = datetime(2026, 10, 10, tzinfo=UTC)

    async with TestSession() as session:
        claimed = await claim_next_run(
            session,
            "dead-before-start",
            60,
            now=recovered_at - timedelta(seconds=120),
        )
        assert claimed is not None

    async with TestSession() as session:
        assert await recover_expired_runs(session, 100, now=recovered_at) == 1
        recovered = await session.get(WorkflowRun, created.json()["id"])
        assert recovered is not None
        assert recovered.status == RunStatus.pending
        assert recovered.lease_owner is None
        assert recovered.lease_expires_at is None

    second_recovered_at = recovered_at + timedelta(minutes=2)
    async with TestSession() as session:
        claimed_again = await claim_next_run(
            session,
            "second-dead-worker",
            60,
            now=recovered_at,
        )
        assert claimed_again is not None
        assert claimed_again.id == created.json()["id"]

    async with TestSession() as session:
        assert await recover_expired_runs(session, 100, now=second_recovered_at) == 1

    events = (await client.get(f"/v1/runs/{created.json()['id']}/recovery-events")).json()
    assert [event["outcome"] for event in events] == ["requeued", "requeued"]
    assert [event["expired_lease_owner"] for event in events] == [
        "dead-before-start",
        "second-dead-worker",
    ]
    assert [event["created_at"] for event in events] == [
        "2026-10-10T00:00:00",
        "2026-10-10T00:02:00",
    ]


async def test_run_recovery_events_support_opt_in_cursor_pagination(
    client: AsyncClient,
) -> None:
    workflow = await create_workflow(client)
    first_run = await client.post(
        f"/v1/workflows/{workflow['id']}/runs",
        json={"inputs": {}},
        headers={"Prefer": "respond-async"},
    )
    foreign_run = await client.post(
        f"/v1/workflows/{workflow['id']}/runs",
        json={"inputs": {}},
        headers={"Prefer": "respond-async"},
    )
    assert first_run.status_code == 202
    assert foreign_run.status_code == 202

    base_time = datetime(2026, 11, 21, tzinfo=UTC)
    events = [
        WorkflowRunRecoveryEvent(
            run_id=first_run.json()["id"],
            outcome=RunRecoveryOutcome.requeued,
            expired_lease_owner="worker-a",
            lease_expired_at=base_time - timedelta(minutes=1),
            created_at=base_time,
        ),
        WorkflowRunRecoveryEvent(
            run_id=first_run.json()["id"],
            outcome=RunRecoveryOutcome.failed,
            expired_lease_owner="worker-b",
            lease_expired_at=base_time + timedelta(minutes=1),
            created_at=base_time + timedelta(minutes=2),
        ),
        WorkflowRunRecoveryEvent(
            run_id=foreign_run.json()["id"],
            outcome=RunRecoveryOutcome.failed,
            expired_lease_owner="foreign-worker",
            lease_expired_at=base_time,
            created_at=base_time + timedelta(minutes=1),
        ),
    ]
    async with TestSession() as session:
        session.add_all(events)
        await session.commit()

    url = f"/v1/runs/{first_run.json()['id']}/recovery-events"
    unbounded = await client.get(url)
    first = await client.get(url, params={"limit": 1})
    cursor = first.headers.get("X-Next-Cursor")
    second = await client.get(url, params={"limit": 1, "cursor": cursor})
    missing_limit = await client.get(url, params={"cursor": cursor})
    invalid = await client.get(url, params={"limit": 1, "cursor": "missing"})
    foreign = await client.get(url, params={"limit": 1, "cursor": events[2].id})

    assert [event["outcome"] for event in unbounded.json()] == ["requeued", "failed"]
    assert "X-Next-Cursor" not in unbounded.headers
    assert [event["outcome"] for event in first.json()] == ["requeued"]
    assert cursor == first.json()[0]["id"]
    assert [event["outcome"] for event in second.json()] == ["failed"]
    assert "X-Next-Cursor" not in second.headers
    assert missing_limit.status_code == 422
    assert missing_limit.json() == {
        "detail": {"code": "run_recovery_event_pagination_limit_required"}
    }
    assert invalid.status_code == 422
    assert invalid.json() == {"detail": {"code": "invalid_run_recovery_event_cursor"}}
    assert foreign.status_code == 422
    assert foreign.json() == {"detail": {"code": "invalid_run_recovery_event_cursor"}}
    assert (await client.get(url, params={"limit": 0})).status_code == 422
    assert (await client.get(url, params={"limit": 101})).status_code == 422


async def test_run_recovery_events_filter_by_outcome(client: AsyncClient) -> None:
    workflow = await create_workflow(client)
    run = await client.post(
        f"/v1/workflows/{workflow['id']}/runs",
        json={"inputs": {}},
        headers={"Prefer": "respond-async"},
    )
    assert run.status_code == 202

    base_time = datetime(2026, 11, 22, tzinfo=UTC)
    events = [
        WorkflowRunRecoveryEvent(
            run_id=run.json()["id"],
            outcome=outcome,
            expired_lease_owner=worker,
            lease_expired_at=base_time + timedelta(minutes=index),
            created_at=base_time + timedelta(minutes=index),
        )
        for index, (outcome, worker) in enumerate(
            (
                (RunRecoveryOutcome.requeued, "safe-worker"),
                (RunRecoveryOutcome.failed, "failed-worker-a"),
                (RunRecoveryOutcome.failed, "failed-worker-b"),
            )
        )
    ]
    async with TestSession() as session:
        session.add_all(events)
        await session.commit()

    url = f"/v1/runs/{run.json()['id']}/recovery-events"
    requeued = await client.get(url, params={"outcome": "requeued"})
    first_failed = await client.get(url, params={"outcome": "failed", "limit": 1})
    cursor = first_failed.headers.get("X-Next-Cursor")
    second_failed = await client.get(
        url,
        params={"outcome": "failed", "limit": 1, "cursor": cursor},
    )
    invalid = await client.get(url, params={"outcome": "unknown"})

    assert [event["expired_lease_owner"] for event in requeued.json()] == ["safe-worker"]
    assert [event["expired_lease_owner"] for event in first_failed.json()] == ["failed-worker-a"]
    assert cursor == first_failed.json()[0]["id"]
    assert [event["expired_lease_owner"] for event in second_failed.json()] == ["failed-worker-b"]
    assert "X-Next-Cursor" not in second_failed.headers
    assert invalid.status_code == 422


async def test_run_recovery_events_filter_by_creation_time_and_paginate(
    client: AsyncClient,
) -> None:
    workflow = await create_workflow(client)
    run = await client.post(
        f"/v1/workflows/{workflow['id']}/runs",
        json={"inputs": {}},
        headers={"Prefer": "respond-async"},
    )
    assert run.status_code == 202

    base_time = datetime(2026, 11, 23, tzinfo=UTC)
    events = [
        WorkflowRunRecoveryEvent(
            run_id=run.json()["id"],
            outcome=(RunRecoveryOutcome.requeued if index % 2 == 0 else RunRecoveryOutcome.failed),
            expired_lease_owner=f"worker-{index}",
            lease_expired_at=base_time + timedelta(minutes=index),
            created_at=base_time + timedelta(minutes=index),
        )
        for index in range(5)
    ]
    async with TestSession() as session:
        session.add_all(events)
        await session.commit()

    url = f"/v1/runs/{run.json()['id']}/recovery-events"
    bounds = {
        "created_from": "2026-11-23T01:01:00+01:00",
        "created_before": "2026-11-23T00:05:00Z",
    }
    bounded = await client.get(url, params=bounds)
    first = await client.get(
        url,
        params={**bounds, "outcome": "failed", "limit": 1},
    )
    second = await client.get(
        url,
        params={
            **bounds,
            "outcome": "failed",
            "limit": 1,
            "cursor": first.headers["X-Next-Cursor"],
        },
    )

    assert [event["expired_lease_owner"] for event in bounded.json()] == [
        "worker-1",
        "worker-2",
        "worker-3",
        "worker-4",
    ]
    assert first.json() + second.json() == [
        event for event in bounded.json() if event["outcome"] == "failed"
    ]
    assert "X-Next-Cursor" not in second.headers


async def test_run_recovery_events_filter_by_expired_owner_and_paginate(
    client: AsyncClient,
) -> None:
    workflow = await create_workflow(client)
    run = await client.post(
        f"/v1/workflows/{workflow['id']}/runs",
        json={"inputs": {}},
        headers={"Prefer": "respond-async"},
    )
    assert run.status_code == 202

    base_time = datetime(2026, 11, 25, tzinfo=UTC)
    owners_and_outcomes = (
        ("worker-a", RunRecoveryOutcome.requeued),
        ("worker-b", RunRecoveryOutcome.failed),
        ("worker-a", RunRecoveryOutcome.failed),
        ("Worker-A", RunRecoveryOutcome.failed),
    )
    events = [
        WorkflowRunRecoveryEvent(
            run_id=run.json()["id"],
            outcome=outcome,
            expired_lease_owner=owner,
            lease_expired_at=base_time + timedelta(minutes=index),
            created_at=base_time + timedelta(minutes=index),
        )
        for index, (owner, outcome) in enumerate(owners_and_outcomes)
    ]
    async with TestSession() as session:
        session.add_all(events)
        await session.commit()

    url = f"/v1/runs/{run.json()['id']}/recovery-events"
    params = {"expired_lease_owner": "worker-a", "limit": 1}
    first = await client.get(url, params=params)
    second = await client.get(
        url,
        params={**params, "cursor": first.headers["X-Next-Cursor"]},
    )
    failed = await client.get(
        url,
        params={"expired_lease_owner": "worker-a", "outcome": "failed"},
    )
    wrong_case = await client.get(url, params={"expired_lease_owner": "Worker-A"})
    missing = await client.get(url, params={"expired_lease_owner": "missing-worker"})

    assert first.json() + second.json() == [
        event
        for event in (await client.get(url)).json()
        if event["expired_lease_owner"] == "worker-a"
    ]
    assert "X-Next-Cursor" not in second.headers
    assert [event["id"] for event in failed.json()] == [events[2].id]
    assert [event["id"] for event in wrong_case.json()] == [events[3].id]
    assert missing.json() == []
    assert (await client.get(url, params={"expired_lease_owner": ""})).status_code == 422
    assert (await client.get(url, params={"expired_lease_owner": "w" * 256})).status_code == 422


async def test_run_recovery_event_time_filter_rejects_invalid_ranges(
    client: AsyncClient,
) -> None:
    workflow = await create_workflow(client)
    run = await client.post(
        f"/v1/workflows/{workflow['id']}/runs",
        json={"inputs": {}},
        headers={"Prefer": "respond-async"},
    )
    assert run.status_code == 202

    url = f"/v1/runs/{run.json()['id']}/recovery-events"
    reversed_range = await client.get(
        url,
        params={
            "created_from": "2026-11-23T00:05:00Z",
            "created_before": "2026-11-23T00:01:00Z",
        },
    )
    naive_bound = await client.get(
        url,
        params={"created_from": "2026-11-23T00:01:00"},
    )

    assert reversed_range.status_code == 422
    assert reversed_range.json() == {
        "detail": {
            "code": "invalid_run_recovery_event_time_range",
            "reason": "created_from_must_precede_created_before",
        }
    }
    assert naive_bound.status_code == 422
    assert naive_bound.json() == {
        "detail": {
            "code": "invalid_run_recovery_event_time_range",
            "reason": "timezone_required",
            "field": "created_from",
        }
    }


async def test_run_recovery_events_filter_by_lease_expiry_and_paginate(
    client: AsyncClient,
) -> None:
    workflow = await create_workflow(client)
    run = await client.post(
        f"/v1/workflows/{workflow['id']}/runs",
        json={"inputs": {}},
        headers={"Prefer": "respond-async"},
    )
    assert run.status_code == 202

    base_time = datetime(2026, 11, 27, tzinfo=UTC)
    owners_and_outcomes = (
        ("worker-a", RunRecoveryOutcome.failed),
        ("worker-a", RunRecoveryOutcome.failed),
        ("worker-b", RunRecoveryOutcome.failed),
        ("worker-a", RunRecoveryOutcome.requeued),
        ("worker-a", RunRecoveryOutcome.failed),
    )
    events = [
        WorkflowRunRecoveryEvent(
            run_id=run.json()["id"],
            outcome=outcome,
            expired_lease_owner=owner,
            lease_expired_at=base_time + timedelta(minutes=index),
            created_at=base_time + timedelta(hours=1, minutes=index),
        )
        for index, (owner, outcome) in enumerate(owners_and_outcomes)
    ]
    async with TestSession() as session:
        session.add_all(events)
        await session.commit()

    url = f"/v1/runs/{run.json()['id']}/recovery-events"
    bounds = {
        "lease_expired_from": "2026-11-27T01:01:00+01:00",
        "lease_expired_before": "2026-11-27T00:05:00Z",
    }
    bounded = await client.get(url, params=bounds)
    filters = {
        **bounds,
        "expired_lease_owner": "worker-a",
        "outcome": "failed",
        "limit": 1,
    }
    first = await client.get(url, params=filters)
    second = await client.get(
        url,
        params={**filters, "cursor": first.headers["X-Next-Cursor"]},
    )

    assert [event["id"] for event in bounded.json()] == [event.id for event in events[1:]]
    assert [event["id"] for event in first.json() + second.json()] == [
        events[1].id,
        events[4].id,
    ]
    assert "X-Next-Cursor" not in second.headers


async def test_run_recovery_event_lease_expiry_filter_rejects_invalid_ranges(
    client: AsyncClient,
) -> None:
    workflow = await create_workflow(client)
    run = await client.post(
        f"/v1/workflows/{workflow['id']}/runs",
        json={"inputs": {}},
        headers={"Prefer": "respond-async"},
    )
    assert run.status_code == 202

    url = f"/v1/runs/{run.json()['id']}/recovery-events"
    reversed_range = await client.get(
        url,
        params={
            "lease_expired_from": "2026-11-27T00:05:00Z",
            "lease_expired_before": "2026-11-27T00:01:00Z",
        },
    )
    naive_bound = await client.get(
        url,
        params={"lease_expired_from": "2026-11-27T00:01:00"},
    )

    assert reversed_range.status_code == 422
    assert reversed_range.json() == {
        "detail": {
            "code": "invalid_run_recovery_event_lease_expiry_range",
            "reason": "lease_expired_from_must_precede_lease_expired_before",
        }
    }
    assert naive_bound.status_code == 422
    assert naive_bound.json() == {
        "detail": {
            "code": "invalid_run_recovery_event_lease_expiry_range",
            "reason": "timezone_required",
            "field": "lease_expired_from",
        }
    }


async def test_run_recovery_events_in_descending_order(client: AsyncClient) -> None:
    workflow = await create_workflow(client)
    run = await client.post(
        f"/v1/workflows/{workflow['id']}/runs",
        json={"inputs": {}},
        headers={"Prefer": "respond-async"},
    )
    foreign_run = await client.post(
        f"/v1/workflows/{workflow['id']}/runs",
        json={"inputs": {}},
        headers={"Prefer": "respond-async"},
    )
    assert run.status_code == 202
    assert foreign_run.status_code == 202

    base_time = datetime(2026, 12, 9, tzinfo=UTC)
    events = [
        WorkflowRunRecoveryEvent(
            id="00000000-0000-0000-0000-000000000041",
            run_id=run.json()["id"],
            outcome=RunRecoveryOutcome.failed,
            expired_lease_owner="worker-a",
            lease_expired_at=base_time - timedelta(minutes=2),
            created_at=base_time,
        ),
        WorkflowRunRecoveryEvent(
            id="00000000-0000-0000-0000-000000000042",
            run_id=run.json()["id"],
            outcome=RunRecoveryOutcome.failed,
            expired_lease_owner="worker-a",
            lease_expired_at=base_time - timedelta(minutes=1),
            created_at=base_time,
        ),
        WorkflowRunRecoveryEvent(
            id="00000000-0000-0000-0000-000000000043",
            run_id=run.json()["id"],
            outcome=RunRecoveryOutcome.failed,
            expired_lease_owner="worker-a",
            lease_expired_at=base_time,
            created_at=base_time + timedelta(minutes=1),
        ),
        WorkflowRunRecoveryEvent(
            id="00000000-0000-0000-0000-000000000044",
            run_id=run.json()["id"],
            outcome=RunRecoveryOutcome.failed,
            expired_lease_owner="worker-a",
            lease_expired_at=base_time + timedelta(minutes=1),
            created_at=base_time + timedelta(minutes=2),
        ),
        WorkflowRunRecoveryEvent(
            id="00000000-0000-0000-0000-000000000040",
            run_id=foreign_run.json()["id"],
            outcome=RunRecoveryOutcome.failed,
            expired_lease_owner="worker-a",
            lease_expired_at=base_time,
            created_at=base_time + timedelta(minutes=3),
        ),
    ]
    async with TestSession() as session:
        session.add_all(events)
        await session.commit()

    url = f"/v1/runs/{run.json()['id']}/recovery-events"
    params = {
        "outcome": "failed",
        "expired_lease_owner": "worker-a",
        "created_from": "2026-12-09T00:00:00Z",
        "created_before": "2026-12-09T00:03:00Z",
        "lease_expired_from": "2026-12-08T23:58:00Z",
        "lease_expired_before": "2026-12-09T00:02:00Z",
        "order": "desc",
        "limit": 2,
    }
    first_page = await client.get(url, params=params)
    cursor = first_page.headers.get("X-Next-Cursor")
    second_page = await client.get(url, params={**params, "cursor": cursor})
    invalid_order = await client.get(url, params={"order": "newest"})

    assert [event["id"] for event in first_page.json()] == [
        "00000000-0000-0000-0000-000000000044",
        "00000000-0000-0000-0000-000000000043",
    ]
    assert cursor == "00000000-0000-0000-0000-000000000043"
    assert [event["id"] for event in second_page.json()] == [
        "00000000-0000-0000-0000-000000000042",
        "00000000-0000-0000-0000-000000000041",
    ]
    assert "X-Next-Cursor" not in second_page.headers
    assert invalid_order.status_code == 422


async def test_run_recovery_event_summary_counts_time_bounded_outcomes(
    client: AsyncClient,
) -> None:
    workflow = await create_workflow(client)
    run = await client.post(
        f"/v1/workflows/{workflow['id']}/runs",
        json={"inputs": {}},
        headers={"Prefer": "respond-async"},
    )
    assert run.status_code == 202

    base_time = datetime(2026, 11, 24, tzinfo=UTC)
    events = [
        WorkflowRunRecoveryEvent(
            run_id=run.json()["id"],
            outcome=(RunRecoveryOutcome.requeued if index % 2 == 0 else RunRecoveryOutcome.failed),
            expired_lease_owner=f"worker-{index}",
            lease_expired_at=base_time + timedelta(minutes=index),
            created_at=base_time + timedelta(minutes=index),
        )
        for index in range(5)
    ]
    async with TestSession() as session:
        session.add_all(events)
        await session.commit()

    summary_url = f"/v1/runs/{run.json()['id']}/recovery-events/summary"
    unbounded = await client.get(summary_url)
    bounded = await client.get(
        summary_url,
        params={
            "created_from": "2026-11-24T01:01:00+01:00",
            "created_before": "2026-11-24T00:04:00Z",
        },
    )
    empty = await client.get(
        summary_url,
        params={"created_from": "2026-11-24T00:10:00Z"},
    )
    missing = await client.get("/v1/runs/not-found/recovery-events/summary")
    invalid = await client.get(
        summary_url,
        params={
            "created_from": "2026-11-24T00:05:00Z",
            "created_before": "2026-11-24T00:01:00Z",
        },
    )

    assert unbounded.json() == {
        "run_id": run.json()["id"],
        "total": 5,
        "counts": {"requeued": 3, "failed": 2},
    }
    assert bounded.json() == {
        "run_id": run.json()["id"],
        "total": 3,
        "counts": {"requeued": 1, "failed": 2},
    }
    assert empty.json() == {
        "run_id": run.json()["id"],
        "total": 0,
        "counts": {"requeued": 0, "failed": 0},
    }
    assert missing.status_code == 404
    assert missing.json() == {"detail": "Run not found"}
    assert invalid.status_code == 422
    assert invalid.json()["detail"]["code"] == "invalid_run_recovery_event_time_range"


async def test_run_recovery_event_summary_filters_by_expired_owner(
    client: AsyncClient,
) -> None:
    workflow = await create_workflow(client)
    run = await client.post(
        f"/v1/workflows/{workflow['id']}/runs",
        json={"inputs": {}},
        headers={"Prefer": "respond-async"},
    )
    assert run.status_code == 202

    base_time = datetime(2026, 11, 26, tzinfo=UTC)
    owners_and_outcomes = (
        ("worker-a", RunRecoveryOutcome.requeued),
        ("worker-b", RunRecoveryOutcome.failed),
        ("worker-a", RunRecoveryOutcome.failed),
        ("Worker-A", RunRecoveryOutcome.failed),
    )
    events = [
        WorkflowRunRecoveryEvent(
            run_id=run.json()["id"],
            outcome=outcome,
            expired_lease_owner=owner,
            lease_expired_at=base_time + timedelta(minutes=index),
            created_at=base_time + timedelta(minutes=index),
        )
        for index, (owner, outcome) in enumerate(owners_and_outcomes)
    ]
    async with TestSession() as session:
        session.add_all(events)
        await session.commit()

    summary_url = f"/v1/runs/{run.json()['id']}/recovery-events/summary"
    owner = await client.get(summary_url, params={"expired_lease_owner": "worker-a"})
    bounded = await client.get(
        summary_url,
        params={
            "expired_lease_owner": "worker-a",
            "created_from": "2026-11-26T00:01:00Z",
        },
    )
    wrong_case = await client.get(
        summary_url,
        params={"expired_lease_owner": "Worker-A"},
    )
    missing = await client.get(
        summary_url,
        params={"expired_lease_owner": "missing-worker"},
    )

    assert owner.json() == {
        "run_id": run.json()["id"],
        "total": 2,
        "counts": {"requeued": 1, "failed": 1},
    }
    assert bounded.json() == {
        "run_id": run.json()["id"],
        "total": 1,
        "counts": {"requeued": 0, "failed": 1},
    }
    assert wrong_case.json() == {
        "run_id": run.json()["id"],
        "total": 1,
        "counts": {"requeued": 0, "failed": 1},
    }
    assert missing.json() == {
        "run_id": run.json()["id"],
        "total": 0,
        "counts": {"requeued": 0, "failed": 0},
    }
    assert (await client.get(summary_url, params={"expired_lease_owner": ""})).status_code == 422
    assert (
        await client.get(summary_url, params={"expired_lease_owner": "w" * 256})
    ).status_code == 422


async def test_run_recovery_event_summary_filters_by_lease_expiry(
    client: AsyncClient,
) -> None:
    workflow = await create_workflow(client)
    run = await client.post(
        f"/v1/workflows/{workflow['id']}/runs",
        json={"inputs": {}},
        headers={"Prefer": "respond-async"},
    )
    assert run.status_code == 202

    base_time = datetime(2026, 11, 28, tzinfo=UTC)
    owners_and_outcomes = (
        ("worker-a", RunRecoveryOutcome.requeued),
        ("worker-a", RunRecoveryOutcome.failed),
        ("worker-b", RunRecoveryOutcome.requeued),
        ("worker-a", RunRecoveryOutcome.failed),
        ("worker-a", RunRecoveryOutcome.requeued),
    )
    events = [
        WorkflowRunRecoveryEvent(
            run_id=run.json()["id"],
            outcome=outcome,
            expired_lease_owner=owner,
            lease_expired_at=base_time + timedelta(minutes=index),
            created_at=base_time + timedelta(hours=1, minutes=index),
        )
        for index, (owner, outcome) in enumerate(owners_and_outcomes)
    ]
    async with TestSession() as session:
        session.add_all(events)
        await session.commit()

    summary_url = f"/v1/runs/{run.json()['id']}/recovery-events/summary"
    bounds = {
        "lease_expired_from": "2026-11-28T01:01:00+01:00",
        "lease_expired_before": "2026-11-28T00:04:00Z",
    }
    bounded = await client.get(summary_url, params=bounds)
    owner = await client.get(
        summary_url,
        params={**bounds, "expired_lease_owner": "worker-a"},
    )
    empty = await client.get(
        summary_url,
        params={"lease_expired_from": "2026-11-28T00:10:00Z"},
    )
    reversed_range = await client.get(
        summary_url,
        params={
            "lease_expired_from": "2026-11-28T00:05:00Z",
            "lease_expired_before": "2026-11-28T00:01:00Z",
        },
    )
    naive_bound = await client.get(
        summary_url,
        params={"lease_expired_from": "2026-11-28T00:01:00"},
    )

    assert bounded.json() == {
        "run_id": run.json()["id"],
        "total": 3,
        "counts": {"requeued": 1, "failed": 2},
    }
    assert owner.json() == {
        "run_id": run.json()["id"],
        "total": 2,
        "counts": {"requeued": 0, "failed": 2},
    }
    assert empty.json() == {
        "run_id": run.json()["id"],
        "total": 0,
        "counts": {"requeued": 0, "failed": 0},
    }
    assert reversed_range.status_code == 422
    assert reversed_range.json() == {
        "detail": {
            "code": "invalid_run_recovery_event_lease_expiry_range",
            "reason": "lease_expired_from_must_precede_lease_expired_before",
        }
    }
    assert naive_bound.status_code == 422
    assert naive_bound.json() == {
        "detail": {
            "code": "invalid_run_recovery_event_lease_expiry_range",
            "reason": "timezone_required",
            "field": "lease_expired_from",
        }
    }


async def test_run_recovery_events_build_native_cursor_predicates(
    client: AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workflow = await create_workflow(client)
    run = await client.post(
        f"/v1/workflows/{workflow['id']}/runs",
        json={"inputs": {}},
        headers={"Prefer": "respond-async"},
    )
    assert run.status_code == 202

    base_time = datetime(2026, 11, 21, tzinfo=UTC)
    events = [
        WorkflowRunRecoveryEvent(
            run_id=run.json()["id"],
            outcome=RunRecoveryOutcome.requeued,
            expired_lease_owner="worker-a",
            lease_expired_at=base_time - timedelta(minutes=1),
            created_at=base_time,
        ),
        WorkflowRunRecoveryEvent(
            run_id=run.json()["id"],
            outcome=RunRecoveryOutcome.failed,
            expired_lease_owner="worker-b",
            lease_expired_at=base_time,
            created_at=base_time + timedelta(minutes=1),
        ),
    ]
    async with TestSession() as session:
        session.add_all(events)
        await session.commit()
        monkeypatch.setattr(session.get_bind().dialect, "name", "postgresql")
        result = await list_run_recovery_events(
            run.json()["id"],
            session,
            Response(),
            created_from=base_time + timedelta(minutes=1),
            created_before=base_time + timedelta(minutes=2),
            lease_expired_from=base_time,
            lease_expired_before=base_time + timedelta(minutes=1),
            limit=1,
            cursor=events[0].id,
        )
        result_desc = await list_run_recovery_events(
            run.json()["id"],
            session,
            Response(),
            order="desc",
            limit=1,
            cursor=events[1].id,
        )
        summary = await summarize_run_recovery_events(
            run.json()["id"],
            session,
            created_from=base_time + timedelta(minutes=1),
            created_before=base_time + timedelta(minutes=2),
            lease_expired_from=base_time,
            lease_expired_before=base_time + timedelta(minutes=1),
        )
        workflow_summary = await summarize_workflow_recovery_events(
            workflow["id"],
            session,
            expired_lease_owner="worker-b",
            created_from=base_time + timedelta(minutes=1),
            created_before=base_time + timedelta(minutes=2),
            lease_expired_from=base_time,
            lease_expired_before=base_time + timedelta(minutes=1),
        )
        workflow_events = await list_workflow_recovery_events(
            workflow["id"],
            session,
            Response(),
            outcome=RunRecoveryOutcome.failed,
            expired_lease_owner="worker-b",
            created_from=base_time + timedelta(minutes=1),
            created_before=base_time + timedelta(minutes=2),
            lease_expired_from=base_time,
            lease_expired_before=base_time + timedelta(minutes=1),
            limit=1,
            cursor=events[0].id,
        )
        workflow_events_desc = await list_workflow_recovery_events(
            workflow["id"],
            session,
            Response(),
            order="desc",
            limit=1,
            cursor=events[1].id,
        )

    assert [event.outcome for event in result] == [RunRecoveryOutcome.failed]
    assert [event.outcome for event in result_desc] == [RunRecoveryOutcome.requeued]
    assert summary.model_dump(mode="json") == {
        "run_id": run.json()["id"],
        "total": 1,
        "counts": {"requeued": 0, "failed": 1},
    }
    assert workflow_summary.model_dump(mode="json") == {
        "workflow_id": workflow["id"],
        "total": 1,
        "counts": {"requeued": 0, "failed": 1},
    }
    assert [event.outcome for event in workflow_events] == [RunRecoveryOutcome.failed]
    assert [event.outcome for event in workflow_events_desc] == [RunRecoveryOutcome.requeued]


async def test_worker_reports_when_queue_is_empty() -> None:
    processed = await run_worker_once(TestSession, Settings(app_env="test"))
    assert processed is False


def test_worker_heartbeat_must_precede_lease_expiry() -> None:
    with pytest.raises(ValueError, match="heartbeat interval"):
        Settings(worker_lease_seconds=5, worker_heartbeat_seconds=5)


def test_worker_metrics_port_is_bounded() -> None:
    with pytest.raises(ValueError, match="greater than or equal to 1"):
        Settings(worker_metrics_port=0)


async def test_approval_step_rejects_replay_safe_configuration(client: AsyncClient) -> None:
    response = await client.post(
        "/v1/workflows",
        json={
            "name": "Invalid replay policy",
            "definition": {
                "steps": [
                    {
                        "key": "review",
                        "type": "approval",
                        "replay_safe": True,
                    }
                ]
            },
        },
    )

    assert response.status_code == 422
    assert "replay safety" in response.text


async def test_validation_and_not_found_responses(client: AsyncClient) -> None:
    invalid_target = await client.post(
        "/v1/workflows",
        json={
            "name": "Invalid",
            "definition": {"steps": [{"key": "bad", "type": "tool", "input": "x"}]},
        },
    )
    invalid_budget = await client.post(
        "/v1/workflows",
        json={
            "name": "Invalid budget",
            "definition": {
                "max_runtime_seconds": 0,
                "steps": [{"key": "valid", "type": "llm", "input": "x"}],
            },
        },
    )
    invalid_token_budget = await client.post(
        "/v1/workflows",
        json={
            "name": "Invalid token budget",
            "definition": {
                "max_total_tokens": 0,
                "steps": [{"key": "valid", "type": "llm", "input": "x"}],
            },
        },
    )
    invalid_cost_budget = await client.post(
        "/v1/workflows",
        json={
            "name": "Invalid cost budget",
            "definition": {
                "max_estimated_cost_usd": 0,
                "steps": [{"key": "valid", "type": "llm", "input": "x"}],
            },
        },
    )
    invalid_dependency_graph = await client.post(
        "/v1/workflows",
        json={
            "name": "Invalid dependency graph",
            "definition": {
                "steps": [
                    {
                        "key": "first",
                        "type": "tool",
                        "tool": "echo",
                        "depends_on": ["second"],
                    },
                    {
                        "key": "second",
                        "type": "tool",
                        "tool": "echo",
                        "depends_on": ["first"],
                    },
                ]
            },
        },
    )
    invalid_parallel_workflow = await client.post(
        "/v1/workflows",
        json={
            "name": "Invalid parallel workflow",
            "definition": {
                "max_parallel_steps": 2,
                "steps": [{"key": "only", "type": "tool", "tool": "echo"}],
            },
        },
    )
    invalid_approval = await client.post(
        "/v1/workflows",
        json={
            "name": "Invalid approval",
            "definition": {
                "steps": [
                    {
                        "key": "review",
                        "type": "approval",
                        "provider": "fake",
                    }
                ]
            },
        },
    )
    missing = await client.get("/v1/runs/not-found")
    missing_approval = await client.post(
        "/v1/runs/not-found/approval",
        json={"decision": "approve"},
    )
    assert invalid_target.status_code == 422
    assert invalid_budget.status_code == 422
    assert invalid_token_budget.status_code == 422
    assert invalid_cost_budget.status_code == 422
    assert invalid_dependency_graph.status_code == 422
    assert invalid_parallel_workflow.status_code == 422
    assert invalid_approval.status_code == 422
    assert missing.status_code == 404
    assert missing_approval.status_code == 404
