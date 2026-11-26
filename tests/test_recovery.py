"""Regression tests for crash recovery:

* OOM settlement (partial results + release + batch shrink) is atomic;
* a half-written settlement resumes from the last complete progress;
* restart heals jobs where every document is already terminal;
* resume returns the completed status and adds no dispatch rows;
* resume uses the recovered ``current_batch_size`` and only pending docs.
"""

from __future__ import annotations

import asyncio
import time

import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.db import Database
from app.main import create_app
from app.node import SimulatedClassificationNode
from app.runner import RunManager


def _db(tmp_path, name="recovery.db") -> Database:
    db = Database(str(tmp_path / name))
    db.seed_node_settings(512, 0)
    return db


def _make_docs(n: int, size: int = 50) -> list[dict]:
    return [
        {"doc_id": f"D{i:02d}", "content": "普通短文本", "vram_estimate_mb": size}
        for i in range(n)
    ]


# ------------------------------------------------------------- atomic OOM write


def test_settle_oom_batch_commits_partial_release_and_shrink_together(tmp_path):
    db = _db(tmp_path, "atomic.db")
    db.create_job("J", _make_docs(6), initial_batch_size=4, vram_limit_mb=512)
    claimed = db.claim_next_batch("J", 4, "owner-1", 512)
    assert [d["seq"] for d in claimed] == [0, 1, 2, 3]

    db.settle_oom_batch(
        "J",
        succeeded=[
            {"seq": 0, "category": "finance", "confidence": 0.9},
            {"seq": 1, "category": "sports", "confidence": 0.8},
        ],
        release_seqs=[2, 3],
        new_batch_size=2,
        owner="owner-1",
    )

    counts = db.status_counts("J")
    assert counts["succeeded"] == 2
    assert counts["pending"] == 4  # released 2 + never claimed 4,5
    assert counts["processing"] == 0
    assert db.get_job("J")["current_batch_size"] == 2
    db.close()


def test_settle_oom_batch_rolls_back_as_one_unit_on_error(tmp_path, monkeypatch):
    import app.db as db_module

    db = _db(tmp_path, "rollback.db")
    db.create_job("J", _make_docs(4), initial_batch_size=4, vram_limit_mb=512)
    db.claim_next_batch("J", 4, "owner-1", 512)

    # Stand in for the hard crash hook: fail after the compound writes but
    # before COMMIT.  The method must roll the whole settlement back.
    def crash(_point):
        raise RuntimeError("simulated crash before commit")

    monkeypatch.setattr(db_module, "maybe_crash", crash)
    with pytest.raises(RuntimeError):
        db.settle_oom_batch(
            "J",
            succeeded=[{"seq": 0, "category": "finance", "confidence": 0.9}],
            release_seqs=[1, 2, 3],
            new_batch_size=2,
            owner="owner-1",
        )
    monkeypatch.undo()

    # Nothing from the compound settlement is visible: the claim alone is
    # the last complete state, so all four rows are still processing and the
    # batch size is unchanged.
    counts = db.status_counts("J")
    assert counts["processing"] == 4
    assert counts["succeeded"] == 0 and counts["pending"] == 0
    assert db.get_job("J")["current_batch_size"] == 4

    # Standard restart recovery then completes the job exactly once.
    reset_docs, interrupted = db.reset_stale_work()
    assert reset_docs == 4 and interrupted == 0  # job row still 'pending'
    node = SimulatedClassificationNode(db, model_resident_mb=128)
    asyncio.run(RunManager(db, node).run_job("J"))
    job = db.get_job("J")
    assert job["status"] == "completed"
    assert db.status_counts("J")["succeeded"] == 4
    dispatches = db.list_dispatches("J")
    assert sorted({d["seq"] for d in dispatches}) == [0, 1, 2, 3]
    db.close()


# ------------------------------------------------- all-terminal job healing @db


@pytest.mark.parametrize("stale_status", ["interrupted", "running", "error", "pending"])
@pytest.mark.parametrize("with_failure", [False, True])
def test_restart_heals_all_terminal_jobs_from_any_stale_status(
    tmp_path, stale_status, with_failure
):
    db = _db(tmp_path, f"heal-{stale_status}-{with_failure}.db")
    db.create_job("J", _make_docs(3), initial_batch_size=2, vram_limit_mb=4096)
    db.mark_succeeded("J", 0, "finance", 0.9)
    db.mark_succeeded("J", 1, "tech", 0.9)
    if with_failure:
        db.mark_failed("J", 2, "x", "boom")
    else:
        db.mark_succeeded("J", 2, "health", 0.9)
    db.set_job_status("J", stale_status)

    report = db.recover_after_restart()

    expected = "completed_with_failures" if with_failure else "completed"
    job = db.get_job("J")
    assert job["status"] == expected
    assert job["finished_at"] is not None
    assert report["completed_jobs"] == 1
    assert report["reset_documents"] == 0
    db.close()


def test_old_database_already_interrupted_is_healed_on_next_boot(tmp_path):
    """Old build already flipped running -> interrupted; new boot must heal."""
    db = _db(tmp_path, "old.db")
    db.create_job("OLD", _make_docs(2), 2, 4096)
    db.set_job_status("OLD", "running", set_started=True)
    db.mark_succeeded("OLD", 0, "finance", 0.9)
    db.mark_succeeded("OLD", 1, "tech", 0.9)

    # Buggy old build's startup turns it into interrupted but cannot finish it.
    db.reset_stale_work()
    assert db.get_job("OLD")["status"] == "completed"  # fixed build heals at once

    # Emulate a genuinely old file that is already sitting at 'interrupted'.
    db.set_job_status("OLD", "interrupted")
    reset_docs, interrupted = db.reset_stale_work()
    assert db.get_job("OLD")["status"] == "completed"
    assert interrupted == 0 and reset_docs == 0

    # Idempotent: another recovery pass changes nothing.
    report = db.recover_after_restart()
    assert report["completed_jobs"] == 0
    assert db.get_job("OLD")["status"] == "completed"
    db.close()


def test_interrupted_job_with_open_documents_stays_interrupted(tmp_path):
    db = _db(tmp_path, "open.db")
    db.create_job("J", _make_docs(4), 2, 4096)
    db.set_job_status("J", "running")
    db.mark_succeeded("J", 0, "finance", 0.9)
    db.claim_next_batch("J", 2, "dead-owner", 4096)  # seq 1,2 processing

    reset_docs, interrupted = db.reset_stale_work()
    assert reset_docs == 2
    assert interrupted == 1
    assert db.get_job("J")["status"] == "interrupted"
    counts = db.status_counts("J")
    assert counts["succeeded"] == 1 and counts["pending"] == 3
    db.close()


# ------------------------------------------------- recovered batch size resume


def test_resume_uses_recovered_batch_size_and_only_unfinished(tmp_path):
    db = _db(tmp_path, "size.db")
    db.create_job("J", _make_docs(10), initial_batch_size=4, vram_limit_mb=4096)
    # A previous OOM shrink committed current_batch_size=2 and one success.
    db.mark_succeeded("J", 0, "finance", 0.9)
    db.update_current_batch_size("J", 2)
    db.set_job_status("J", "interrupted")

    node = SimulatedClassificationNode(db, model_resident_mb=128)
    asyncio.run(RunManager(db, node).run_job("J"))

    assert db.get_job("J")["status"] == "completed"
    rows = db.list_dispatches("J")
    # seq 0 terminal before resume -> never dispatched.
    assert all(r["seq"] != 0 for r in rows)
    # Every post-recovery claim batch holds at most the recovered size (2).
    per_batch: dict[str, int] = {}
    for r in rows:
        per_batch[r["batch_id"]] = per_batch.get(r["batch_id"], 0) + 1
    assert max(per_batch.values()) <= 2
    assert sorted({r["seq"] for r in rows}) == list(range(1, 10))
    db.close()


def test_half_written_success_settlement_resumes_from_committed_prefix(tmp_path):
    db = _db(tmp_path, "half.db")
    db.create_job("J", _make_docs(4), 4, 4096)
    db.set_job_status("J", "running")
    db.claim_next_batch("J", 4, "dead-owner", 4096)
    # Kill after the first result mark committed; the other three were still
    # processing when the process died.
    db.mark_succeeded("J", 0, "finance", 0.91)

    reset_docs, _ = db.reset_stale_work()
    assert reset_docs == 3
    node = SimulatedClassificationNode(db, model_resident_mb=128)
    asyncio.run(RunManager(db, node).run_job("J"))

    job = db.get_job("J")
    assert job["status"] == "completed"
    docs = {d["seq"]: d for d in db.list_documents("J")}
    assert docs[0]["category"] == "finance"  # committed prefix untouched
    per_seq: dict[int, int] = {}
    for r in db.list_dispatches("J"):
        per_seq[r["seq"]] = per_seq.get(r["seq"], 0) + 1
    # seq 0 was dispatched once before the crash and never re-dispatched;
    # seq 1..3 were orphaned and safely dispatched one more time.
    assert per_seq[0] == 1
    assert all(per_seq[s] == 2 for s in (1, 2, 3))
    assert db.status_counts("J")["succeeded"] == 4
    db.close()


# ------------------------------------------------------------------- HTTP/API


def _settings(tmp_path, name: str) -> Settings:
    return Settings(
        db_path=str(tmp_path / name),
        default_vram_limit_mb=4096,
        default_batch_size=4,
        default_delay_ms=0,
        model_resident_mb=128,
        doc_base_mb=48,
        mb_per_100_chars=4,
    )


def _wait_terminal(client: TestClient, job_id: str, timeout: float = 10):
    deadline = time.time() + timeout
    while time.time() < deadline:
        body = client.get(f"/jobs/{job_id}").json()
        if body["status"] in ("completed", "completed_with_failures", "error"):
            return body
        time.sleep(0.02)
    raise AssertionError("job did not finish")


def test_resume_heals_all_terminal_interrupted_and_never_adds_dispatches(tmp_path):
    settings = _settings(tmp_path, "api-heal.db")
    app = create_app(settings)
    with TestClient(app) as client:
        r = client.post(
            "/jobs",
            json={
                "job_id": "STUCK",
                "batch_size": 2,
                "vram_limit_mb": 4096,
                "documents": [
                    {"id": "a", "text": "银行金融财报"},
                    {"id": "b", "text": "球队体育比赛"},
                ],
            },
        )
        assert r.status_code == 201
        _wait_terminal(client, "STUCK")

        db: Database = app.state.db
        before = db.list_dispatches("STUCK")
        # Simulate the crash-before-final-status / old-build stuck row.
        db.set_job_status("STUCK", "interrupted")

        # GET itself reconciles the factual state.
        got = client.get("/jobs/STUCK").json()
        assert got["status"] == "completed"

        # Put the stale status back and exercise the resume contract.
        db.set_job_status("STUCK", "interrupted")
        r1 = client.post("/jobs/STUCK/resume")
        assert r1.status_code == 200
        b1 = r1.json()
        assert b1["started"] is False and b1["running"] is False
        assert b1["status"] == "completed"

        after1 = db.list_dispatches("STUCK")
        assert len(after1) == len(before)

        # A second resume reports completion and still adds no dispatch rows.
        r2 = client.post("/jobs/STUCK/resume")
        assert r2.json()["status"] == "completed"
        after2 = db.list_dispatches("STUCK")
        assert len(after2) == len(before) == len(after1)


def test_startup_lifespan_heals_old_database_file(tmp_path):
    """An old DB file with an all-terminal 'interrupted' job is healed on boot."""
    db_path = str(tmp_path / "old-file.db")
    old = Database(db_path)
    old.seed_node_settings(512, 0)
    old.create_job("OLD-FILE", _make_docs(2), 2, 4096)
    old.mark_succeeded("OLD-FILE", 0, "finance", 0.9)
    old.mark_failed("OLD-FILE", 1, "document_exceeds_vram_limit", "old")
    old.set_job_status("OLD-FILE", "interrupted")  # old build left it stuck
    old.close()

    settings = _settings(tmp_path, "old-file.db")
    with TestClient(create_app(settings)) as client:
        body = client.get("/jobs/OLD-FILE").json()
        assert body["status"] == "completed_with_failures"
        health = client.get("/health").json()
        assert health["stale_reset_on_startup"]["completed_jobs"] == 1
        r = client.post("/jobs/OLD-FILE/resume").json()
        assert r["status"] == "completed_with_failures"
        assert r["started"] is False
