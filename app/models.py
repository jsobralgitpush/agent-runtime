import uuid
from datetime import datetime
from enum import StrEnum
from typing import Any

from sqlalchemy import (
    JSON,
    DateTime,
    Enum,
    Float,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship
from sqlalchemy.sql import func


class Base(DeclarativeBase):
    pass


class RunStatus(StrEnum):
    pending = "pending"
    running = "running"
    waiting = "waiting"
    completed = "completed"
    failed = "failed"


class WorkflowLifecycleAction(StrEnum):
    archived = "archived"
    restored = "restored"


class RunRecoveryOutcome(StrEnum):
    requeued = "requeued"
    failed = "failed"


class Workflow(Base):
    __tablename__ = "workflows"
    __table_args__ = (
        Index("ix_workflows_idempotency_key", "idempotency_key", unique=True),
        Index("ix_workflows_archived_at", "archived_at"),
        Index("ix_workflows_created_id", "created_at", "id"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=lambda: str(uuid.uuid4()))
    name: Mapped[str] = mapped_column(String(120), index=True)
    idempotency_key: Mapped[str | None] = mapped_column(String(255), nullable=True)
    description: Mapped[str | None] = mapped_column(Text, nullable=True)
    definition: Mapped[dict[str, Any]] = mapped_column(JSON)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    archived_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    runs: Mapped[list["WorkflowRun"]] = relationship(back_populates="workflow")


class WorkflowLifecycleEvent(Base):
    __tablename__ = "workflow_lifecycle_events"
    __table_args__ = (
        Index(
            "ix_workflow_lifecycle_events_workflow_created_id",
            "workflow_id",
            "created_at",
            "id",
        ),
        Index(
            "ix_workflow_lifecycle_events_workflow_action_created_id",
            "workflow_id",
            "action",
            "created_at",
            "id",
        ),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=lambda: str(uuid.uuid4()))
    workflow_id: Mapped[str] = mapped_column(ForeignKey("workflows.id", ondelete="CASCADE"))
    action: Mapped[WorkflowLifecycleAction] = mapped_column(
        Enum(
            WorkflowLifecycleAction,
            native_enum=False,
            create_constraint=True,
            name="workflowlifecycleaction",
        )
    )
    reason: Mapped[str | None] = mapped_column(String(1000), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class WorkflowRun(Base):
    __tablename__ = "workflow_runs"
    __table_args__ = (
        UniqueConstraint("workflow_id", "idempotency_key"),
        Index("ix_workflow_runs_status_lease_expires_at", "status", "lease_expires_at"),
        Index("ix_workflow_runs_workflow_created_id", "workflow_id", "created_at", "id"),
        Index(
            "ix_workflow_runs_workflow_status_created_id",
            "workflow_id",
            "status",
            "created_at",
            "id",
        ),
        Index("ix_workflow_runs_workflow_completed_at", "workflow_id", "completed_at"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=lambda: str(uuid.uuid4()))
    workflow_id: Mapped[str] = mapped_column(ForeignKey("workflows.id", ondelete="CASCADE"))
    idempotency_key: Mapped[str | None] = mapped_column(String(255), nullable=True)
    status: Mapped[RunStatus] = mapped_column(
        Enum(RunStatus, native_enum=False, create_constraint=True, name="runstatus"),
        default=RunStatus.pending,
    )
    inputs: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    trace_context: Mapped[dict[str, str] | None] = mapped_column(JSON, nullable=True)
    output: Mapped[Any | None] = mapped_column(JSON, nullable=True)
    error: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    lease_owner: Mapped[str | None] = mapped_column(String(255), nullable=True)
    lease_expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    heartbeat_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    workflow: Mapped[Workflow] = relationship(back_populates="runs")
    steps: Mapped[list["StepRun"]] = relationship(
        back_populates="run", order_by="StepRun.position", cascade="all, delete-orphan"
    )


class WorkflowRunRecoveryEvent(Base):
    __tablename__ = "workflow_run_recovery_events"
    __table_args__ = (
        Index(
            "ix_workflow_run_recovery_events_run_created_id",
            "run_id",
            "created_at",
            "id",
        ),
        Index(
            "ix_workflow_run_recovery_events_run_outcome_created_id",
            "run_id",
            "outcome",
            "created_at",
            "id",
        ),
        Index(
            "ix_workflow_run_recovery_events_run_owner_created_id",
            "run_id",
            "expired_lease_owner",
            "created_at",
            "id",
        ),
        Index(
            "ix_workflow_run_recovery_events_run_expiry_created_id",
            "run_id",
            "lease_expired_at",
            "created_at",
            "id",
        ),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=lambda: str(uuid.uuid4()))
    run_id: Mapped[str] = mapped_column(ForeignKey("workflow_runs.id", ondelete="CASCADE"))
    outcome: Mapped[RunRecoveryOutcome] = mapped_column(
        Enum(
            RunRecoveryOutcome,
            native_enum=False,
            create_constraint=True,
            name="runrecoveryoutcome",
        )
    )
    expired_lease_owner: Mapped[str | None] = mapped_column(String(255), nullable=True)
    lease_expired_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class StepRun(Base):
    __tablename__ = "step_runs"
    __table_args__ = (UniqueConstraint("run_id", "step_key"),)

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=lambda: str(uuid.uuid4()))
    run_id: Mapped[str] = mapped_column(ForeignKey("workflow_runs.id", ondelete="CASCADE"))
    step_key: Mapped[str] = mapped_column(String(80))
    position: Mapped[int] = mapped_column(Integer)
    step_type: Mapped[str] = mapped_column(String(20))
    status: Mapped[RunStatus] = mapped_column(
        Enum(RunStatus, native_enum=False, create_constraint=True, name="runstatus"),
        default=RunStatus.pending,
    )
    attempts: Mapped[int] = mapped_column(Integer, default=0)
    input: Mapped[Any | None] = mapped_column(JSON, nullable=True)
    output: Mapped[Any | None] = mapped_column(JSON, nullable=True)
    error: Mapped[str | None] = mapped_column(Text, nullable=True)
    latency_ms: Mapped[float | None] = mapped_column(Float, nullable=True)
    prompt_tokens: Mapped[int | None] = mapped_column(Integer, nullable=True)
    completion_tokens: Mapped[int | None] = mapped_column(Integer, nullable=True)
    estimated_cost_usd: Mapped[float | None] = mapped_column(Float, nullable=True)
    provider: Mapped[str | None] = mapped_column(String(80), nullable=True)
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    run: Mapped[WorkflowRun] = relationship(back_populates="steps")
