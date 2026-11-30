from __future__ import annotations

import json
import re
import sqlite3
import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
import yaml

from agent_tasks.common.config import (
    BillingConfig,
    ControllerSettings,
    ProjectTargetConfig,
    SentryGlobalConfig,
    TargetsConfig,
)
from agent_tasks.common.models import (
    ExceptionSummary,
    IssueStatus,
    SanitizedSentryBundle,
    StackFrameSummary,
    TokenUsageSummary,
    TriageReport,
    WorkerEnvelope,
)
from agent_tasks.common.state import IssueRecord, StateStore
from agent_tasks.tasks.billing_guard import BillingMonitorTask, compute_billing_cycle
from agent_tasks.tasks.sentry_triage.orchestrator import SentryTriageTask
from agent_tasks.tasks.sentry_triage.sentry_client import sanitize_sentry_issue_and_event
from agent_tasks.worker_main import (
    DEFAULT_WORKER_MAX_MODEL_CALLS,
    DEFAULT_WORKER_MAX_TOOL_CALLS,
    DEFAULT_WORKER_MAX_TOTAL_TOKENS,
    _capture_git_diff,
    _extract_uv_workspace_packages,
    _prepare_project_venv,
    _resolve_sdk_budget_config,
    run_worker,
)


def _git(repo: Path, *args: str) -> str:
    proc = subprocess.run(
        ["git", "-C", str(repo), *args],
        check=True,
        capture_output=True,
        text=True,
    )
    return proc.stdout.strip()


def _init_git_repo(repo: Path) -> None:
    repo.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "init", "-b", "main", str(repo)], check=True, capture_output=True)
    _git(repo, "config", "user.name", "Test")
    _git(repo, "config", "user.email", "test@example.com")


def _make_settings(
    tmp_path: Path,
    targets: TargetsConfig | None = None,
    *,
    sentry_token: str = "sntryu_test",
) -> ControllerSettings:
    targets_path = tmp_path / "targets.yaml"
    cfg = targets or TargetsConfig(
        projects={"python-fastapi": ProjectTargetConfig(github_repo="lodbrok-app/rattlsnek")}
    )
    targets_path.write_text(yaml.safe_dump(cfg.model_dump()), encoding="utf-8")
    return ControllerSettings(
        state_dir=tmp_path,
        targets_config_path=targets_path,
        sentry_auth_token=sentry_token,
        target_github_token="ghp_test",
        slack_bot_token="xoxb-test",
        slack_app_token="xapp-test",
        slack_channel_id="C_SENTRY",
    )


# ---------------------------------------------------------------------------
# Fix 1: SDK Budgets, Patch Salvage & Workspace Venv Pre-Warm
# ---------------------------------------------------------------------------


def test_sdk_budget_config_defaults_and_env_overrides() -> None:
    assert _resolve_sdk_budget_config({}) == (
        DEFAULT_WORKER_MAX_MODEL_CALLS,
        DEFAULT_WORKER_MAX_TOOL_CALLS,
        DEFAULT_WORKER_MAX_TOTAL_TOKENS,
    )
    assert _resolve_sdk_budget_config({}) == (80, 160, 1_000_000)

    assert _resolve_sdk_budget_config(
        {
            "WORKER_MAX_MODEL_CALLS": "120",
            "WORKER_MAX_TOOL_CALLS": "240",
            "WORKER_MAX_TOTAL_TOKENS": "1500000",
        }
    ) == (120, 240, 1_500_000)

    # Non-positive or malformed values fall back to defaults
    assert _resolve_sdk_budget_config(
        {
            "WORKER_MAX_MODEL_CALLS": "0",
            "WORKER_MAX_TOOL_CALLS": "-5",
            "WORKER_MAX_TOTAL_TOKENS": "not-an-int",
        }
    ) == (80, 160, 1_000_000)


@pytest.mark.asyncio
async def test_run_worker_salvages_patch_on_sdk_budget_exhaustion(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    work_dir = tmp_path / "work"
    session_dir = tmp_path / "session"
    artifacts_dir = tmp_path / "artifacts"
    memory_dir = tmp_path / "memory"
    _init_git_repo(work_dir)
    artifacts_dir.mkdir()
    memory_dir.mkdir()

    (work_dir / "app.py").write_text("VALUE = 1\n", encoding="utf-8")
    _git(work_dir, "add", ".")
    _git(work_dir, "commit", "-m", "init")
    (artifacts_dir / "task_prompt.md").write_text("Fix app.py", encoding="utf-8")

    async def fake_sdk_worker(**_kwargs: Any) -> tuple[Any, str, str, TokenUsageSummary, str]:
        (work_dir / "app.py").write_text("VALUE = 2\n", encoding="utf-8")
        return (
            None,
            "conv-budget-1",
            "MAX_MODEL_CALLS_EXCEEDED",
            TokenUsageSummary(prompt_tokens=100_000, output_tokens=5_000, total_tokens=105_000),
            "gemini-4-hydrogen",
        )

    monkeypatch.setattr("agent_tasks.worker_main._run_sdk_worker", fake_sdk_worker)
    monkeypatch.setenv("ISSUE_ID", "sentry-budget-1")
    monkeypatch.setenv("SHORT_ID", "PYTHON-FASTAPI-2H")
    monkeypatch.setenv("PROJECT_SLUG", "python-fastapi")
    monkeypatch.setenv("TURN", "1")
    monkeypatch.setenv("WORK_DIR", str(work_dir))
    monkeypatch.setenv("SESSION_DIR", str(session_dir))
    monkeypatch.setenv("ARTIFACTS_DIR", str(artifacts_dir))
    monkeypatch.setenv("MEMORY_DIR", str(memory_dir))
    monkeypatch.setenv("WORKER_BACKEND", "sdk")
    monkeypatch.setenv("WORKER_AUTO_VENV", "0")

    await run_worker()

    envelope = WorkerEnvelope.model_validate_json(
        (artifacts_dir / "result.json").read_text(encoding="utf-8")
    )
    assert envelope.has_patch is True
    assert envelope.stop_reason == "MAX_MODEL_CALLS_EXCEEDED"
    assert envelope.report is not None
    assert envelope.report.confidence == "low"
    assert envelope.report.tests_passed is False
    assert "MAX_MODEL_CALLS_EXCEEDED" in envelope.report.root_cause
    assert "MAX_MODEL_CALLS_EXCEEDED" in envelope.report.risk_notes
    assert envelope.report.affected_files == ["app.py"]
    assert "+VALUE = 2" in (artifacts_dir / "fix.patch").read_text(encoding="utf-8")


@pytest.mark.asyncio
async def test_orchestrator_salvages_patch_without_report_and_surfaces_stop_reason(
    tmp_path: Path,
) -> None:
    settings = _make_settings(tmp_path)
    store = StateStore(tmp_path / "state.sqlite3")

    triage_posts: list[dict[str, Any]] = []
    failure_posts: list[str] = []
    channel = AsyncMock()
    channel.resolve_channel_for_task = lambda _k: "C_SENTRY"

    async def _post_triage(**kwargs: Any) -> str:
        triage_posts.append(kwargs)
        return "ts-salvaged-1"

    async def _post_channel(text: str, **_kwargs: Any) -> str:
        failure_posts.append(text)
        return "ts-fail-1"

    channel.post_triage_result = AsyncMock(side_effect=_post_triage)
    channel.post_channel_message = AsyncMock(side_effect=_post_channel)

    class FakeRunner:
        async def get_job_terminal_state(self, _issue_id: str, _turn: int) -> str | None:
            return "succeeded"

    task = SentryTriageTask(
        settings=settings,
        state=store,
        channel=channel,
        job_runner=FakeRunner(),  # type: ignore[arg-type]
        heartbeat_cb=lambda: None,
    )

    # Case A: report=None + non-empty fix.patch -> salvage & route to AWAITING_REVIEW
    store.register_if_new(
        issue_id="salvage-1",
        short_id="PYTHON-FASTAPI-2E",
        project_slug="python-fastapi",
        github_repo="lodbrok-app/rattlsnek",
        default_branch="main",
        title="Budget hit after editing",
        permalink="https://sentry.io/issues/salvage-1/",
    )
    store.mark_status("salvage-1", IssueStatus.RUNNING)
    art_a = task.artifact_dir("salvage-1")
    (art_a / "fix.patch").write_text(
        "diff --git a/rattlsnek/api/views.py b/rattlsnek/api/views.py\n"
        "--- a/rattlsnek/api/views.py\n"
        "+++ b/rattlsnek/api/views.py\n"
        "@@ -1 +1 @@\n-old\n+new\n",
        encoding="utf-8",
    )
    (art_a / "result.json").write_text(
        WorkerEnvelope(
            issue_id="salvage-1",
            turn=1,
            conversation_id="conv-salvage-1",
            model="gemini-4-hydrogen",
            stop_reason="MAX_TOOL_CALLS_EXCEEDED",
            has_patch=True,
            patch_stats=" rattlsnek/api/views.py | 2 +-\n 1 file changed, 1 insertion(+), 1 deletion(-)",
            report=None,
        ).model_dump_json(),
        encoding="utf-8",
    )

    # Case B: report=None + NO patch -> FAILED with clear stop_reason error (not status=succeeded)
    store.register_if_new(
        issue_id="nopatch-1",
        short_id="PYTHON-EDGE-16",
        project_slug="python-fastapi",
        github_repo="lodbrok-app/rattlsnek",
        default_branch="main",
        title="Budget hit without patch",
        permalink="https://sentry.io/issues/nopatch-1/",
    )
    store.mark_status("nopatch-1", IssueStatus.RUNNING)
    art_b = task.artifact_dir("nopatch-1")
    (art_b / "fix.patch").write_text("", encoding="utf-8")
    (art_b / "result.json").write_text(
        WorkerEnvelope(
            issue_id="nopatch-1",
            turn=1,
            conversation_id="conv-nopatch-1",
            model="gemini-4-hydrogen",
            stop_reason="MAX_TOTAL_TOKENS_EXCEEDED",
            has_patch=False,
            report=None,
        ).model_dump_json(),
        encoding="utf-8",
    )

    await task._reconcile_running_jobs()

    rec_a = store.get_by_issue_id("salvage-1")
    assert rec_a is not None
    assert rec_a.status == IssueStatus.AWAITING_REVIEW
    assert rec_a.thread_ts == "ts-salvaged-1"
    assert rec_a.affected_files == ["rattlsnek/api/views.py"]
    assert len(triage_posts) == 1
    salvaged_report: TriageReport = triage_posts[0]["report"]
    assert salvaged_report.confidence == "low"
    assert salvaged_report.tests_passed is False
    assert "MAX_TOOL_CALLS_EXCEEDED" in salvaged_report.root_cause
    assert "MAX_TOOL_CALLS_EXCEEDED" in salvaged_report.risk_notes

    rec_b = store.get_by_issue_id("nopatch-1")
    assert rec_b is not None
    assert rec_b.status == IssueStatus.FAILED
    assert rec_b.last_error is not None
    assert "MAX_TOTAL_TOKENS_EXCEEDED" in rec_b.last_error
    assert "TriageReport" in rec_b.last_error
    assert len(failure_posts) == 1
    assert "MAX_TOTAL_TOKENS_EXCEEDED" in failure_posts[0]


@pytest.mark.asyncio
async def test_prepare_project_venv_prewarms_uv_workspace_from_verify_hint(tmp_path: Path) -> None:
    assert _extract_uv_workspace_packages(
        "cd rattlsnek && uv sync --package edge --package=edge_utils && uv run pytest"
    ) == ["edge", "edge_utils"]
    # Ignores unsafe names and non-sync commands
    assert _extract_uv_workspace_packages("uv run --package bogus; uv sync --package $(bad)") == []

    # Build a minimal uv workspace with uv.lock inside a monorepo subdirectory
    repo = tmp_path / "monorepo"
    _init_git_repo(repo)
    ws_root = repo / "rattlsnek"
    pkg_dir = ws_root / "edge" / "src" / "edge"
    pkg_dir.mkdir(parents=True)
    (ws_root / "pyproject.toml").write_text(
        "[tool.uv.workspace]\nmembers = ['edge']\n",
        encoding="utf-8",
    )
    (ws_root / "edge" / "pyproject.toml").write_text(
        '[build-system]\nrequires = ["hatchling"]\nbuild-backend = "hatchling.build"\n'
        '[project]\nname = "edge"\nversion = "0.1.0"\nrequires-python = ">=3.12"\ndependencies = []\n'
        '[tool.hatch.build.targets.wheel]\npackages = ["src/edge"]\n',
        encoding="utf-8",
    )
    (pkg_dir / "__init__.py").write_text("MARKER = 'workspace-ok'\n", encoding="utf-8")

    # Generate uv.lock offline-safe (zero external deps)
    subprocess.run(["uv", "lock"], cwd=ws_root, check=True, capture_output=True, text=True)
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "init workspace")

    # Without --package in verify_hint -> workspace is still skipped
    assert (
        await _prepare_project_venv(repo, focus_subdir="rattlsnek", venv_dir=tmp_path / "v_skip")
        is None
    )

    # With verify_hint specifying `cd rattlsnek && uv sync --package edge` -> pre-warms out-of-tree!
    out_venv = tmp_path / "v_ws_edge"
    installed = await _prepare_project_venv(
        repo,
        focus_subdir="",
        verify_hint="cd rattlsnek && uv sync --package edge && uv run pytest edge",
        venv_dir=out_venv,
        timeout_seconds=60,
    )
    assert installed == out_venv
    py_bin = out_venv / "bin" / "python"
    assert py_bin.is_file()
    check_proc = subprocess.run(
        [str(py_bin), "-c", "import edge; print(edge.MARKER)"],
        check=True,
        capture_output=True,
        text=True,
    )
    assert check_proc.stdout.strip() == "workspace-ok"

    # Monorepo working tree remains untouched (no .venv, no lockfile mutation)
    diff_text, _ = _capture_git_diff(repo)
    assert diff_text == ""
    assert not (ws_root / ".venv").exists()


# ---------------------------------------------------------------------------
# Fix 2: Do Not Coalesce / Silence Issues With Valid Patches
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_locus_coalescing_preserves_issue_with_patch_and_coalesces_unpatched(
    tmp_path: Path,
) -> None:
    settings = _make_settings(tmp_path)
    store = StateStore(tmp_path / "state.sqlite3")

    triage_posts: list[str] = []
    thread_msgs: list[tuple[str, str]] = []
    channel = AsyncMock()
    channel.resolve_channel_for_task = lambda _k: "C_SENTRY"

    async def _post_triage(record: IssueRecord, **_kw: Any) -> str:
        triage_posts.append(record.issue_id)
        return f"ts-{record.issue_id}"

    async def _post_thread(ts: str, text: str, **_kw: Any) -> None:
        thread_msgs.append((ts, text))

    channel.post_triage_result = AsyncMock(side_effect=_post_triage)
    channel.post_thread_message = AsyncMock(side_effect=_post_thread)

    class FakeRunner:
        async def get_job_terminal_state(self, _issue_id: str, _turn: int) -> str | None:
            return "succeeded"

    task = SentryTriageTask(
        settings=settings,
        state=store,
        channel=channel,
        job_runner=FakeRunner(),  # type: ignore[arg-type]
        heartbeat_cb=lambda: None,
    )

    # Existing open thread with NO patch touching `rattlsnek/api/routes.py`
    store.register_if_new(
        issue_id="iss-2j",
        short_id="PYTHON-FASTAPI-2J",
        project_slug="python-fastapi",
        github_repo="lodbrok-app/rattlsnek",
        default_branch="main",
        title="Existing thread",
        permalink="https://sentry.io/issues/iss-2j/",
    )
    store.mark_status(
        "iss-2j",
        IssueStatus.AWAITING_REVIEW,
        thread_ts="ts-2j",
        channel_id="C_SENTRY",
        affected_files=["rattlsnek/api/routes.py"],
    )

    # New Turn 1 issue touching same file WITH a verified patch -> must NOT be coalesced!
    store.register_if_new(
        issue_id="iss-2k",
        short_id="PYTHON-FASTAPI-2K",
        project_slug="python-fastapi",
        github_repo="lodbrok-app/rattlsnek",
        default_branch="main",
        title="Patched sibling issue",
        permalink="https://sentry.io/issues/iss-2k/",
    )
    store.mark_status("iss-2k", IssueStatus.RUNNING)
    art_2k = task.artifact_dir("iss-2k")
    (art_2k / "fix.patch").write_text(
        "--- a/rattlsnek/api/routes.py\n+++ b/rattlsnek/api/routes.py\n@@ -1 +1 @@\n-a\n+b\n",
        encoding="utf-8",
    )
    (art_2k / "result.json").write_text(
        WorkerEnvelope(
            issue_id="iss-2k",
            turn=1,
            conversation_id="conv-2k",
            model="gemini-4-hydrogen",
            has_patch=True,
            report=TriageReport(
                root_cause="Unhandled None",
                confidence="high",
                affected_files=["rattlsnek/api/routes.py"],
                fix_summary="Guard None check",
                tests_passed=True,
            ),
        ).model_dump_json(),
        encoding="utf-8",
    )

    # Another Turn 1 issue touching same file WITHOUT a patch -> still coalesced!
    store.register_if_new(
        issue_id="iss-2m",
        short_id="PYTHON-FASTAPI-2M",
        project_slug="python-fastapi",
        github_repo="lodbrok-app/rattlsnek",
        default_branch="main",
        title="Unpatched duplicate signal",
        permalink="https://sentry.io/issues/iss-2m/",
    )
    store.mark_status("iss-2m", IssueStatus.RUNNING)
    art_2m = task.artifact_dir("iss-2m")
    (art_2m / "result.json").write_text(
        WorkerEnvelope(
            issue_id="iss-2m",
            turn=1,
            conversation_id="conv-2m",
            model="gemini-4-hydrogen",
            has_patch=False,
            report=TriageReport(
                root_cause="Same route symptom",
                confidence="medium",
                affected_files=["rattlsnek/api/routes.py"],
                fix_summary="No code change needed",
                tests_passed=True,
            ),
        ).model_dump_json(),
        encoding="utf-8",
    )

    await task._reconcile_running_jobs()

    assert triage_posts == ["iss-2k"]
    rec_2k = store.get_by_issue_id("iss-2k")
    assert rec_2k is not None
    assert rec_2k.status == IssueStatus.AWAITING_REVIEW
    assert rec_2k.thread_ts == "ts-iss-2k"

    rec_2m = store.get_by_issue_id("iss-2m")
    assert rec_2m is not None
    assert rec_2m.status == IssueStatus.SILENT
    assert any(
        "Coalesced overlapping" in text and "PYTHON-FASTAPI-2M" in text for _, text in thread_msgs
    )
    assert not any("PYTHON-FASTAPI-2K" in text for _, text in thread_msgs)


# ---------------------------------------------------------------------------
# Fix 3: Node.js 22 LTS + npm in Dockerfile.worker
# ---------------------------------------------------------------------------


def test_dockerfile_worker_installs_node22_and_npm_for_nonroot_user() -> None:
    dockerfile = (Path(__file__).resolve().parents[1] / "Dockerfile.worker").read_text(
        encoding="utf-8"
    )
    assert "DEBIAN_FRONTEND=noninteractive" in dockerfile
    assert "setup_22.x" in dockerfile
    assert "nodejs" in dockerfile
    assert "rm -rf /var/lib/apt/lists/*" in dockerfile
    user_idx = dockerfile.index("USER 1000:1000")
    verify_idx = dockerfile.index("node --version && npm --version")
    assert verify_idx > user_idx


# ---------------------------------------------------------------------------
# Fix 4: Sentry release dict extraction, intake filtering & release-lag gate
# ---------------------------------------------------------------------------


def test_sanitizer_extracts_release_dict_and_tags_fallback(tmp_path: Path) -> None:
    issue = {"id": "101", "shortId": "PY-1", "title": "Boom"}

    # Dict with version + shortVersion
    b1 = sanitize_sentry_issue_and_event(
        issue,
        {
            "eventID": "e1",
            "release": {
                "id": 999,
                "version": "9ae559106c01b3782150856db78f5f2af32f0475",
                "shortVersion": "9ae55910",
            },
        },
        "python-fastapi",
    )
    assert b1.release == "9ae559106c01b3782150856db78f5f2af32f0475"
    assert not b1.release.startswith("{")

    # Dict with only shortVersion
    b2 = sanitize_sentry_issue_and_event(
        issue,
        {"eventID": "e2", "release": {"id": 999, "shortVersion": "v2.3.4"}},
        "python-fastapi",
    )
    assert b2.release == "v2.3.4"

    # Empty/None release falls back to tags["release"]
    b3 = sanitize_sentry_issue_and_event(
        issue,
        {
            "eventID": "e3",
            "release": None,
            "tags": [{"key": "release", "value": "deadbeef1234"}],
        },
        "python-fastapi",
    )
    assert b3.release == "deadbeef1234"

    # Orchestrator _extract_current_ref normalizes legacy stringified dict reprs too
    settings = _make_settings(tmp_path)
    store = StateStore(tmp_path / "state.sqlite3")
    task = SentryTriageTask(
        settings=settings,
        state=store,
        channel=AsyncMock(),
        job_runner=MagicMock(),
        heartbeat_cb=lambda: None,
    )
    rec = store.register_if_new(
        issue_id="101",
        short_id="PY-1",
        project_slug="python-fastapi",
        github_repo="lodbrok-app/rattlsnek",
        default_branch="main",
        title="Boom",
        permalink="",
        last_event_meta=json.dumps(
            {"release": "{'id': 1, 'version': 'abcdef123456', 'shortVersion': 'abcdef12'}"}
        ),
    )
    assert rec is not None
    assert task._extract_current_ref(rec) == "abcdef123456"


@pytest.mark.asyncio
async def test_sentry_poll_filters_ignored_titles_and_frame_paths(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settled_iso = (datetime.now(UTC) - timedelta(minutes=10)).isoformat()
    targets = TargetsConfig(
        sentry=SentryGlobalConfig(
            settle_seconds=60,
            ignore_title_patterns=["Edge device silence fault", r"investor deck access"],
            ignore_frame_path_patterns=["/Users/", r"\.gemini/antigravity/worktrees/"],
        ),
        projects={"python-fastapi": ProjectTargetConfig(github_repo="lodbrok-app/rattlsnek")},
    )
    settings = _make_settings(tmp_path, targets)
    store = StateStore(tmp_path / "state.sqlite3")

    fetched_bundle_ids: list[str] = []
    raw_issues = [
        {
            "id": "ign-title-1",
            "shortId": "PY-1",
            "title": "Edge device silence fault: machine-42",
            "culprit": "edge.watchdog",
            "firstSeen": settled_iso,
            "lastSeen": settled_iso,
            "count": "5",
        },
        {
            "id": "ign-frame-2",
            "shortId": "PY-2",
            "title": "RuntimeError: local test crash",
            "culprit": "api.routes",
            "firstSeen": settled_iso,
            "lastSeen": settled_iso,
            "count": "3",
        },
        {
            "id": "real-err-3",
            "shortId": "PY-3",
            "title": "KeyError: 'sensor_id'",
            "culprit": "api.routes.sensors",
            "firstSeen": settled_iso,
            "lastSeen": settled_iso,
            "count": "3",
        },
    ]

    class FakeSentryClient:
        def __init__(self, **_kwargs: Any) -> None:
            pass

        async def fetch_recent_unresolved_issues(
            self, _project: str, **_kwargs: Any
        ) -> list[dict[str, Any]]:
            return raw_issues

        async def fetch_sanitized_bundle(
            self, raw_issue: dict[str, Any], project_slug: str
        ) -> SanitizedSentryBundle:
            iid = str(raw_issue["id"])
            fetched_bundle_ids.append(iid)
            filename = (
                "/Users/dev/.gemini/antigravity/worktrees/feat/api/routes.py"
                if iid == "ign-frame-2"
                else "/app/rattlsnek/api/routes/sensors.py"
            )
            return SanitizedSentryBundle(
                issue_id=iid,
                short_id=str(raw_issue["shortId"]),
                project_slug=project_slug,
                title=str(raw_issue["title"]),
                culprit=str(raw_issue["culprit"]),
                release="abc1234",
                exceptions=[
                    ExceptionSummary(
                        exc_type="RuntimeError",
                        exc_value="boom",
                        frames=[StackFrameSummary(filename=filename, in_app=True)],
                    )
                ],
            )

    monkeypatch.setattr(
        "agent_tasks.tasks.sentry_triage.orchestrator.SentryClient", FakeSentryClient
    )
    task = SentryTriageTask(
        settings=settings,
        state=store,
        channel=AsyncMock(),
        job_runner=MagicMock(),
        heartbeat_cb=lambda: None,
    )

    await task._poll_sentry_once(targets)

    # Title-filtered issue was skipped BEFORE even fetching its event bundle
    assert "ign-title-1" not in fetched_bundle_ids
    assert "ign-frame-2" in fetched_bundle_ids
    assert store.get_by_issue_id("ign-title-1") is None
    assert store.get_by_issue_id("ign-frame-2") is None
    queued = store.get_by_issue_id("real-err-3")
    assert queued is not None
    assert queued.status == IssueStatus.QUEUED


@pytest.mark.asyncio
async def test_dispatch_skips_stale_release_exceeding_max_release_lag_commits(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    origin = tmp_path / "origin"
    _init_git_repo(origin)
    (origin / "app.py").write_text("v0\n", encoding="utf-8")
    _git(origin, "add", ".")
    _git(origin, "commit", "-m", "v0")
    old_sha = _git(origin, "rev-parse", "HEAD")

    for i in range(1, 5):
        (origin / "app.py").write_text(f"v{i}\n", encoding="utf-8")
        _git(origin, "commit", "-am", f"commit {i}")

    mirror = tmp_path / "mirrors" / "lodbrok-app__rattlsnek.git"
    mirror.parent.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "clone", "--mirror", str(origin), str(mirror)], check=True)

    targets = TargetsConfig(
        sentry=SentryGlobalConfig(max_release_lag_commits=2),
        projects={"python-fastapi": ProjectTargetConfig(github_repo="lodbrok-app/rattlsnek")},
    )
    settings = _make_settings(tmp_path, targets)
    store = StateStore(tmp_path / "state.sqlite3")

    spawned: list[str] = []

    class FakeRunner:
        async def spawn_job(self, record: IssueRecord, _target: Any, **_kw: Any) -> str:
            spawned.append(record.issue_id)
            return f"job-{record.issue_id}"

    async def _fake_sync(_root: Path, _repo: str, _tok: str) -> Path:
        return mirror

    monkeypatch.setattr("agent_tasks.tasks.sentry_triage.orchestrator.sync_bare_mirror", _fake_sync)

    task = SentryTriageTask(
        settings=settings,
        state=store,
        channel=AsyncMock(),
        job_runner=FakeRunner(),  # type: ignore[arg-type]
        heartbeat_cb=lambda: None,
    )

    # 4 commits behind > max_release_lag_commits (2) -> skipped & marked SILENT
    art_dir = task.artifact_dir("stale-1")
    (art_dir / "issue_bundle.json").write_text(
        SanitizedSentryBundle(
            issue_id="stale-1",
            short_id="PY-STALE",
            project_slug="python-fastapi",
            title="Old release error",
            release=old_sha,
        ).model_dump_json(),
        encoding="utf-8",
    )
    store.register_if_new(
        issue_id="stale-1",
        short_id="PY-STALE",
        project_slug="python-fastapi",
        github_repo="lodbrok-app/rattlsnek",
        default_branch="main",
        title="Old release error",
        permalink="",
    )

    await task._dispatch_queued_jobs(targets)

    assert spawned == []
    rec = store.get_by_issue_id("stale-1")
    assert rec is not None
    assert rec.status == IssueStatus.SILENT
    assert rec.resolved_ref == old_sha

    # Disabling lag gate (max_release_lag_commits=0) allows dispatch
    art_dir2 = task.artifact_dir("stale-2")
    (art_dir2 / "issue_bundle.json").write_text(
        SanitizedSentryBundle(
            issue_id="stale-2",
            short_id="PY-STALE-2",
            project_slug="python-fastapi",
            title="Old release error 2",
            release=old_sha,
        ).model_dump_json(),
        encoding="utf-8",
    )
    store.register_if_new(
        issue_id="stale-2",
        short_id="PY-STALE-2",
        project_slug="python-fastapi",
        github_repo="lodbrok-app/rattlsnek",
        default_branch="main",
        title="Old release error 2",
        permalink="",
    )
    targets_disabled = TargetsConfig(
        sentry=SentryGlobalConfig(max_release_lag_commits=0),
        projects={"python-fastapi": ProjectTargetConfig(github_repo="lodbrok-app/rattlsnek")},
    )
    await task._dispatch_queued_jobs(targets_disabled)
    assert spawned == ["stale-2"]


def test_configmap_targets_and_config_example_configure_sentry_gating() -> None:
    repo_root = Path(__file__).resolve().parents[1]
    cm = yaml.safe_load(
        (repo_root / "deploy" / "k3s" / "configmap-targets.yaml").read_text("utf-8")
    )
    cfg = TargetsConfig.model_validate(yaml.safe_load(cm["data"]["targets.yaml"]))
    assert "level:[error,fatal]" in cfg.sentry.lookback_query
    assert cfg.sentry.max_release_lag_commits == 50
    assert any("Edge device silence fault" in p for p in cfg.sentry.ignore_title_patterns)
    assert any("/Users/" in p for p in cfg.sentry.ignore_frame_path_patterns)
    assert any("worktrees" in p for p in cfg.sentry.ignore_frame_path_patterns)
    for pat in [*cfg.sentry.ignore_title_patterns, *cfg.sentry.ignore_frame_path_patterns]:
        re.compile(pat, re.IGNORECASE)

    example = yaml.safe_load((repo_root / "config.example.yaml").read_text("utf-8"))
    sentry_plugin_cfg = example["plugins"]["sentry_triage"]
    assert "level:[error,fatal]" in sentry_plugin_cfg["lookback_query"]
    assert sentry_plugin_cfg["max_release_lag_commits"] == 50
    assert sentry_plugin_cfg["ignore_title_patterns"]
    assert sentry_plugin_cfg["ignore_frame_path_patterns"]


# ---------------------------------------------------------------------------
# Fix 5: Idempotent _reconcile_running_jobs & deduplicated usage_ledger
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_usage_ledger_and_reconcile_are_idempotent_under_channel_post_failures(
    tmp_path: Path,
) -> None:
    targets = TargetsConfig(
        billing=BillingConfig(monthly_credit_usd=100.0, projected_overrun_warn=False),
        projects={"python-fastapi": ProjectTargetConfig(github_repo="lodbrok-app/rattlsnek")},
    )
    settings = _make_settings(tmp_path, targets)
    store = StateStore(tmp_path / "state.sqlite3")

    channel = AsyncMock()
    channel.resolve_channel_for_task = lambda _k: "C_SENTRY"
    channel.resolve_channel = lambda _r: "C_BILLING"
    # Simulate Slack outage on every post method
    channel.post_triage_result = AsyncMock(side_effect=RuntimeError("slack 503 unavailable"))
    channel.post_channel_message = AsyncMock(side_effect=RuntimeError("slack 503 unavailable"))
    channel.post_thread_message = AsyncMock(side_effect=RuntimeError("slack 503 unavailable"))

    job_state = "succeeded"

    class FakeRunner:
        async def get_job_terminal_state(self, _issue_id: str, _turn: int) -> str | None:
            return job_state

    billing = BillingMonitorTask(settings=settings, state=store, channel=channel)
    task = SentryTriageTask(
        settings=settings,
        state=store,
        channel=channel,
        job_runner=FakeRunner(),  # type: ignore[arg-type]
        heartbeat_cb=lambda: None,
        billing_guard=billing,
    )

    # 1. Direct idempotency check on record_worker_turn for same (issue_id, turn)
    store.register_if_new(
        issue_id="spin-1",
        short_id="PYTHON-FASTAPI-2D",
        project_slug="python-fastapi",
        github_repo="lodbrok-app/rattlsnek",
        default_branch="main",
        title="Spinning reconcile test",
        permalink="https://sentry.io/issues/spin-1/",
    )
    store.mark_status("spin-1", IssueStatus.RUNNING)

    art = task.artifact_dir("spin-1")
    (art / "fix.patch").write_text("--- a/a.py\n+++ b/a.py\n@@ -1 +1 @@\n-1\n+2\n", "utf-8")
    env = WorkerEnvelope(
        issue_id="spin-1",
        turn=1,
        conversation_id="conv-spin-1",
        model="gemini-4-hydrogen",
        has_patch=True,
        report=TriageReport(
            root_cause="Bad default",
            confidence="high",
            affected_files=["a.py"],
            fix_summary="Fix default",
            tests_passed=True,
        ),
        usage=TokenUsageSummary(
            prompt_tokens=200_000,
            cached_tokens=0,
            output_tokens=20_000,
            thoughts_tokens=0,
            total_tokens=220_000,
        ),
    )
    (art / "result.json").write_text(env.model_dump_json(), encoding="utf-8")

    # First reconcile: Slack fails, yet DB MUST transition out of RUNNING to AWAITING_REVIEW!
    await task._reconcile_running_jobs()

    rec = store.get_by_issue_id("spin-1")
    assert rec is not None
    assert rec.status == IssueStatus.AWAITING_REVIEW
    assert rec.conversation_id == "conv-spin-1"
    assert rec.affected_files == ["a.py"]
    assert rec.last_error is not None
    assert "Channel post failed" in rec.last_error

    # Even if K8s Job TTL later expires and returns 404 -> "failed", reconcile does NOT overwrite it!
    job_state = "failed"
    await task._reconcile_running_jobs()
    rec_after = store.get_by_issue_id("spin-1")
    assert rec_after is not None
    assert rec_after.status == IssueStatus.AWAITING_REVIEW
    assert channel.post_triage_result.await_count == 1

    # Re-invoking record_worker_turn directly for same (issue_id, turn) must NOT insert a 2nd row
    cost_again = await billing.record_worker_turn(
        record=rec_after,
        envelope=env,
        default_model="gemini-4-hydrogen",
    )
    assert cost_again > 0

    with sqlite3.connect(store.db_path) as conn:
        row_count = conn.execute(
            "SELECT COUNT(*) FROM usage_ledger WHERE issue_id = 'spin-1' AND turn = 1"
        ).fetchone()[0]
    assert row_count == 1

    cycle = compute_billing_cycle(datetime.now(UTC), anchor_day=targets.billing.cycle_anchor_day)
    summary = store.get_cycle_usage_summary(cycle.cycle_key)
    assert summary["job_count"] == 1
    assert summary["spent_usd"] == pytest.approx(cost_again)


@pytest.mark.asyncio
async def test_reconcile_failure_and_coalesce_post_errors_do_not_leave_running(
    tmp_path: Path,
) -> None:
    settings = _make_settings(tmp_path)
    store = StateStore(tmp_path / "state.sqlite3")

    channel = AsyncMock()
    channel.resolve_channel_for_task = lambda _k: "C_SENTRY"
    channel.post_thread_message = AsyncMock(side_effect=RuntimeError("slack down"))
    channel.post_channel_message = AsyncMock(side_effect=RuntimeError("slack down"))

    states = {"fail-1": "failed", "coal-1": "succeeded"}

    class FakeRunner:
        async def get_job_terminal_state(self, issue_id: str, _turn: int) -> str | None:
            return states.get(issue_id)

    task = SentryTriageTask(
        settings=settings,
        state=store,
        channel=channel,
        job_runner=FakeRunner(),  # type: ignore[arg-type]
        heartbeat_cb=lambda: None,
    )

    # Open thread for coalescing target
    store.register_if_new(
        issue_id="open-1",
        short_id="PY-OPEN",
        project_slug="python-fastapi",
        github_repo="lodbrok-app/rattlsnek",
        default_branch="main",
        title="Open issue",
        permalink="",
    )
    store.mark_status(
        "open-1",
        IssueStatus.AWAITING_REVIEW,
        thread_ts="ts-open-1",
        channel_id="C_SENTRY",
        affected_files=["shared.py"],
    )

    # Running failed job
    store.register_if_new(
        issue_id="fail-1",
        short_id="PY-FAIL",
        project_slug="python-fastapi",
        github_repo="lodbrok-app/rattlsnek",
        default_branch="main",
        title="Crashed worker",
        permalink="",
    )
    store.mark_status("fail-1", IssueStatus.RUNNING)

    # Running unpatched coalescable job
    store.register_if_new(
        issue_id="coal-1",
        short_id="PY-COAL",
        project_slug="python-fastapi",
        github_repo="lodbrok-app/rattlsnek",
        default_branch="main",
        title="Coalescable issue",
        permalink="",
    )
    store.mark_status("coal-1", IssueStatus.RUNNING)
    (task.artifact_dir("coal-1") / "result.json").write_text(
        WorkerEnvelope(
            issue_id="coal-1",
            turn=1,
            conversation_id="conv-coal-1",
            model="gemini-4-hydrogen",
            has_patch=False,
            report=TriageReport(
                root_cause="Dup",
                confidence="medium",
                affected_files=["shared.py"],
                fix_summary="No patch",
                tests_passed=True,
            ),
        ).model_dump_json(),
        encoding="utf-8",
    )

    # Both jobs must transition out of RUNNING in a single pass despite Slack errors
    await task._reconcile_running_jobs()

    fail_rec = store.get_by_issue_id("fail-1")
    coal_rec = store.get_by_issue_id("coal-1")
    assert fail_rec is not None and fail_rec.status == IssueStatus.FAILED
    assert coal_rec is not None and coal_rec.status == IssueStatus.SILENT
    assert coal_rec.last_error is not None and "Channel post failed" in coal_rec.last_error
    assert store.count_running() == 0
