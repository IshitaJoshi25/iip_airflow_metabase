"""Identifies *who* is processing data, for lineage columns."""
from __future__ import annotations

import re
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Mapping


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


@dataclass(frozen=True)
class RunContext:
    pipeline_run_id: str
    dag_id: str
    task_id: str

    @property
    def run_slug(self) -> str:
        """Run id made safe for object-storage keys."""
        return re.sub(r"[^A-Za-z0-9_.-]+", "_", self.pipeline_run_id)

    def for_task(self, task_id: str) -> "RunContext":
        return RunContext(self.pipeline_run_id, self.dag_id, task_id)

    @classmethod
    def from_airflow(cls, context: Mapping[str, Any]) -> "RunContext":
        return cls(
            pipeline_run_id=str(context["run_id"]),
            dag_id=context["dag"].dag_id,
            task_id=context["task"].task_id,
        )

    @classmethod
    def local(cls, dag_id: str = "local_script", task_id: str = "manual") -> "RunContext":
        stamp = utc_now().strftime("%Y%m%dT%H%M%SZ")
        return cls(f"local__{stamp}_{uuid.uuid4().hex[:8]}", dag_id, task_id)
