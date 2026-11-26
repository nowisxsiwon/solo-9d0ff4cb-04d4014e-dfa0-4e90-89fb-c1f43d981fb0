#!/usr/bin/env python3
"""Real crash-injection self-test for the recovery flow.

Unlike ``tests/test_recovery.py`` (in-process, monkeypatched rollback), this
script spawns actual uvicorn processes, makes them call ``os._exit(137)`` at
exact write points (equivalent to ``kill -9``), inspects the SQLite file
directly, then starts a fresh process and resumes over HTTP.

Scenarios:

1. ``oom_pre_commit``  -- exit inside the atomic OOM shrink transaction
   before COMMIT: the compound write must be entirely absent (no torn mix).
2. ``oom_after_commit`` -- exit just after the shrink committed: restart must
   reuse the persisted (smaller) batch size and never redispatch the
   committed partial successes.
3. ``all_terminal``     -- exit after every doc is terminal but before the
   job final status write; an old-build ``interrupted`` row is then emulated
   in the DB and must be healed on boot / resume; repeated resume adds no
   dispatch rows.
4. ``half_marks``       -- exit after exactly two per-doc success commits:
   restart continues from that complete prefix.

Stdlib only for the driver; the spawned interpreter needs the project
requirements installed (``pip install -r requirements.txt``).

Usage::

    python scripts/crash_recovery_selftest.py
"""

from __future__ import annotations

import json
import os
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
PASS = "✅ PASS"
FAIL = "❌ FAIL"
INFO = "ℹ️ "


class CheckFailed(Exception):
    pass


def check(cond: bool, msg: str) -> None:
    if not cond:
        raise CheckFailed(msg)
    print(f"{PASS} {msg}")


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class Http:
    def __init__(self, base: str):
        self.base = base

    def get(self, path: str, timeout: float = 10) -> Any:
        with urllib.request.urlopen(self.base + path, timeout=timeout) as r:
            return json.loads(r.read().decode())

    def post(self, path: str, body: dict | None = None) -> tuple[int, Any]:
        data = json.dumps(body or {}).encode()
        req = urllib.request.Request(
            self.base + path,
            data=data,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=10) as r:
                raw = r.read().decode()
                return r.status, json.loads(raw) if raw else None
        except urllib.error.HTTPError as e:
            return e.code, e.read().decode()
        except Exception as exc:  # noqa: BLE001  # connection dropped by os._exit
            return 0, f"{type(exc).__name__}: {exc}"

    def put(self, path: str, body: dict) -> Any:
        data = json.dumps(body).encode()
        req = urllib.request.Request(
            self.base + path,
            data=data,
            headers={"Content-Type": "application/json"},
            method="PUT",
        )
        with urllib.request.urlopen(req, timeout=10) as r:
            return json.loads(r.read().decode())

    def wait_health(self, timeout: float = 40) -> dict:
        deadline = time.time() + timeout
        last = None
        while time.time() < deadline:
            try:
                return self.get("/health")
            except Exception as exc:  # noqa: BLE001
                last = exc
                time.sleep(0.2)
        raise CheckFailed(f"server never became healthy: {last}")

    def wait_terminal(self, job_id: str, timeout: float = 60) -> dict:
        deadline = time.time() + timeout
        status = None
        while time.time() < deadline:
            job = self.get(f"/jobs/{job_id}")
            status = job["status"]
            if status in ("completed", "completed_with_failures", "error"):
                return job
            time.sleep(0.15)
        raise CheckFailed(f"{job_id} did not finish (last={status})")


def spawn_server(
    db_path: str,
    port: int,
    log_fh: Any,
    *,
    crash_at: str | None = None,
    crash_after_marks: int | None = None,
) -> subprocess.Popen:
    env = dict(os.environ)
    env["DB_PATH"] = db_path
    env["PYTHONPATH"] = str(REPO_ROOT)
    env["PYTHONUNBUFFERED"] = "1"
    env["NODE_DELAY_MS"] = "0"
    if crash_at:
        env["CLASSIFIER_CRASH_AT"] = crash_at
    if crash_after_marks is not None:
        env["CLASSIFIER_CRASH_AFTER_SUCCESS_MARKS"] = str(crash_after_marks)
    return subprocess.Popen(
        [
            sys.executable,
            "-m",
            "uvicorn",
            "app.main:app",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--log-level",
            "warning",
        ],
        cwd=str(REPO_ROOT),
        env=env,
        stdout=log_fh,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )


def hard_kill(proc: subprocess.Popen) -> None:
    try:
        os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
    except (ProcessLookupError, PermissionError):
        proc.kill()
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        proc.kill()


def wait_dead(proc: subprocess.Popen, timeout: float = 20) -> int:
    rc = proc.wait(timeout=timeout)
    check(rc != 0, f"crashed server exited with nonzero code (rc={rc})")
    print(f"{INFO}server pid={proc.pid} exited as designed (rc={rc})")
    return rc


def db_rows(db_path: str, sql: str, args: tuple = ()) -> list[tuple]:
    con = sqlite3.connect(db_path)
    try:
        return con.execute(sql, args).fetchall()
    finally:
        con.close()


def db_exec(db_path: str, sql: str, args: tuple = ()) -> None:
    con = sqlite3.connect(db_path)
    try:
        con.execute(sql, args)
        con.commit()
    finally:
        con.close()


def short_docs(n: int) -> list[dict]:
    topics = ["央行银行金融财报", "球队比赛进球体育", "芯片算法人工智能", "医院药物疫苗"]
    return [
        {"id": f"D-{i:02d}", "text": f"文档{i}：{topics[i % 4]}。" * 4}
        for i in range(n)
    ]


# ---------------------------------------------------------------- scenarios


def scenario_oom_pre_commit(workdir: Path) -> None:
    print("\n=== CRASH 1：缩批复合事务 COMMIT 前退出（不允许撕裂状态）===")
    db_path = str(workdir / "oom_pre.db")
    port = free_port()
    log = open(workdir / "oom_pre.log", "ab")  # noqa: SIM115
    proc = spawn_server(db_path, port, log, crash_at="oom_settle_pre_commit")
    http = Http(f"http://127.0.0.1:{port}")
    try:
        http.wait_health()
        code, _ = http.post("/demo/run")  # response may be dropped by os._exit
        print(f"{INFO}POST /demo/run -> {code} (0=连接随崩溃关闭，可接受)")
        wait_dead(proc)

        size = db_rows(
            db_path,
            "SELECT current_batch_size, status FROM jobs WHERE job_id=?",
            ("JOB-DEMO-SHRINK",),
        )[0]
        check(size[0] == 4 and size[1] == "running",
              f"未提交的缩批整体回滚：batch_size 仍为 4、job running（实际 {tuple(size)}）")
        rows = db_rows(
            db_path,
            "SELECT seq, status FROM documents WHERE job_id=? AND seq<=3 ORDER BY seq",
            ("JOB-DEMO-SHRINK",),
        )
        check([s for _, s in rows] == ["processing"] * 4,
              f"复合结算全部不可见，首批 4 篇仍 processing（实际 {rows}）")

        port2 = free_port()
        proc2 = spawn_server(db_path, port2, log)
        http2 = Http(f"http://127.0.0.1:{port2}")
        health = http2.wait_health()
        rec = health["stale_reset_on_startup"]
        check(rec["reset_documents"] >= 4 and rec["interrupted_jobs"] == 1,
              f"重启恢复 {rec}")
        job = http2.get("/jobs/JOB-DEMO-SHRINK")
        check(job["status"] == "interrupted", "仍有未完成文档 -> interrupted")

        code, body = http2.post("/jobs/JOB-DEMO-SHRINK/resume")
        check(code == 200 and body.get("started") is True, f"续跑已启动：{body}")
        job = http2.wait_terminal("JOB-DEMO-SHRINK")
        c = job["counts"]
        check(job["status"] == "completed_with_failures"
              and c["succeeded"] == 7 and c["failed"] == 1,
              f"回滚后整批重派，最终 7 成功 1 失败（实际 {job['status']} {c}）")
        check(job["current_batch_size"] == 1, "最终批大小缩到 1")

        n_before = len(http2.get("/jobs/JOB-DEMO-SHRINK/dispatches")["dispatches"])
        r1 = http2.post("/jobs/JOB-DEMO-SHRINK/resume")[1]
        r2 = http2.post("/jobs/JOB-DEMO-SHRINK/resume")[1]
        n_after = len(http2.get("/jobs/JOB-DEMO-SHRINK/dispatches")["dispatches"])
        check(r1["status"] == r2["status"] == "completed_with_failures",
              f"再次续跑直接返回完成状态：{r1['status']} / {r2['status']}")
        check(n_after == n_before, f"重复续跑不增加派发记录（{n_before} 条不变）")
    finally:
        if proc.poll() is None:
            hard_kill(proc)
        if "proc2" in locals() and proc2.poll() is None:
            hard_kill(proc2)
        log.close()


def scenario_oom_after_commit(workdir: Path) -> None:
    print("\n=== CRASH 2：缩批提交后退出（重启按恢复出的批大小 2 派发）===")
    db_path = str(workdir / "oom_post2.db")
    port = free_port()
    log = open(workdir / "oom_post2.log", "ab")  # noqa: SIM115
    proc = spawn_server(db_path, port, log, crash_at="oom_after_commit")
    http = Http(f"http://127.0.0.1:{port}")
    port2 = free_port()
    proc2 = None
    try:
        http.wait_health()
        http.post("/demo/run")
        wait_dead(proc)

        row = db_rows(
            db_path,
            "SELECT current_batch_size FROM jobs WHERE job_id=?",
            ("JOB-DEMO-SHRINK",),
        )[0]
        check(row[0] == 2, f"缩批已原子提交，current_batch_size=2（实际 {row[0]}）")
        statuses = dict(db_rows(
            db_path,
            "SELECT seq, status FROM documents WHERE job_id=? AND seq<=3",
            ("JOB-DEMO-SHRINK",),
        ))
        check(statuses.get(0) == "succeeded" and statuses.get(1) == "succeeded"
              and statuses.get(2) == "pending" and statuses.get(3) == "pending",
              f"部分成功与退回 pending 同时生效（实际 {statuses}）")

        proc2 = spawn_server(db_path, port2, log)
        http2 = Http(f"http://127.0.0.1:{port2}")
        health = http2.wait_health()
        check(health["stale_reset_on_startup"]["interrupted_jobs"] == 1,
              f"无 processing 残留，running -> interrupted：{health['stale_reset_on_startup']}")
        job = http2.get("/jobs/JOB-DEMO-SHRINK")
        check(job["status"] == "interrupted"
              and job["current_batch_size"] == 2,
              f"续跑前读到 interrupted + 恢复批大小 2（实际 {job['status']}, "
              f"{job['current_batch_size']}）")

        code, body = http2.post("/jobs/JOB-DEMO-SHRINK/resume")
        check(code == 200 and body["started"] is True, f"续跑启动：{body}")
        job = http2.wait_terminal("JOB-DEMO-SHRINK")
        check(job["status"] == "completed_with_failures",
              f"最终 completed_with_failures（实际 {job['status']}）")

        dispatches = http2.get("/jobs/JOB-DEMO-SHRINK/dispatches")["dispatches"]
        # Committed partial successes seq 0/1 have exactly one dispatch row.
        per_seq: dict[int, int] = {}
        new_batches: dict[str, int] = {}
        for r in dispatches:
            per_seq[r["seq"]] = per_seq.get(r["seq"], 0) + 1
            if r["id"] > 4:  # first claim wrote ids 1..4
                new_batches[r["batch_id"]] = new_batches.get(r["batch_id"], 0) + 1
        check(per_seq.get(0) == 1 and per_seq.get(1) == 1,
              f"已提交的部分成功零重派（seq 计数 {per_seq}）")
        check(new_batches and max(new_batches.values()) <= 2,
              f"重启后新批次均不超过恢复出的大小 2（{new_batches}）")
    finally:
        if proc.poll() is None:
            hard_kill(proc)
        if proc2 is not None and proc2.poll() is None:
            hard_kill(proc2)
        log.close()


def scenario_all_terminal(workdir: Path) -> None:
    print("\n=== CRASH 3：逐篇全部处理完、作业结算写入前退出（含旧库 interrupted）===")
    db_path = str(workdir / "all_done.db")
    port = free_port()
    log = open(workdir / "all_done.log", "ab")  # noqa: SIM115
    proc = spawn_server(db_path, port, log, crash_at="before_job_finalize")
    http = Http(f"http://127.0.0.1:{port}")
    port2 = free_port()
    proc2 = None
    job_id = "JOB-CRASH-DONE"
    try:
        http.wait_health()
        huge = "超长归档文献无法载入显存模型" * 800  # ~11200 chars -> >512MB alone
        code, _ = http.post("/jobs", {
            "job_id": job_id,
            "batch_size": 1,
            "documents": [
                {"id": "OK-1", "text": "银行央行金融财报投资"},
                {"id": "OK-2", "text": "球队进球体育联赛"},
                {"id": "BIG", "text": huge},
            ],
        })
        print(f"{INFO}POST /jobs -> {code}（0=连接随崩溃关闭，可接受）")
        wait_dead(proc)

        counts = dict(db_rows(
            db_path,
            "SELECT status, COUNT(*) FROM documents WHERE job_id=? GROUP BY status",
            (job_id,),
        ))
        check(counts.get("succeeded") == 2 and counts.get("failed") == 1,
              f"退出前每篇都已终态：{counts}")
        row = db_rows(
            db_path,
            "SELECT status, finished_at FROM jobs WHERE job_id=?", (job_id,),
        )[0]
        check(row[0] == "running" and row[1] is None,
              f"作业状态/完成时间尚未结算：{tuple(row)}")

        # Emulate a database already converted to 'interrupted' by the old
        # buggy build (the "old library" case).
        db_exec(db_path, "UPDATE jobs SET status='interrupted' WHERE job_id=?",
                (job_id,))

        proc2 = spawn_server(db_path, port2, log)
        http2 = Http(f"http://127.0.0.1:{port2}")
        health = http2.wait_health()
        rec = health["stale_reset_on_startup"]
        check(rec["completed_jobs"] == 1, f"启动时愈合 1 个全终态作业：{rec}")

        job = http2.get(f"/jobs/{job_id}")
        check(job["status"] == "completed_with_failures",
              f"GET 即恢复为 completed_with_failures（实际 {job['status']}）")

        n0 = len(http2.get(f"/jobs/{job_id}/dispatches")["dispatches"])
        r1 = http2.post(f"/jobs/{job_id}/resume")[1]
        n1 = len(http2.get(f"/jobs/{job_id}/dispatches")["dispatches"])
        r2 = http2.post(f"/jobs/{job_id}/resume")[1]
        n2 = len(http2.get(f"/jobs/{job_id}/dispatches")["dispatches"])
        check(r1["started"] is False and r1["status"] == "completed_with_failures",
              f"首次续跑返回完成状态：{r1}")
        check(r2["status"] == "completed_with_failures",
              f"再次续跑仍返回完成状态：{r2['status']}")
        check(n0 == n1 == n2 == 3, f"派发流水始终 3 条不增加（{n0},{n1},{n2}）")
    finally:
        if proc.poll() is None:
            hard_kill(proc)
        if proc2 is not None and proc2.poll() is None:
            hard_kill(proc2)
        log.close()


def scenario_half_marks(workdir: Path) -> None:
    print("\n=== CRASH 4：逐篇结算写到一半退出（从最近完整提交的进度继续）===")
    db_path = str(workdir / "half_marks.db")
    port = free_port()
    log = open(workdir / "half_marks.log", "ab")  # noqa: SIM115
    proc = spawn_server(db_path, port, log, crash_after_marks=2)
    http = Http(f"http://127.0.0.1:{port}")
    port2 = free_port()
    proc2 = None
    job_id = "JOB-CRASH-MARKS"
    try:
        http.wait_health()
        http.post("/jobs", {
            "job_id": job_id,
            "batch_size": 4,
            "vram_limit_mb": 4096,
            "documents": short_docs(6),
        })
        wait_dead(proc)

        statuses = [r[0] for r in db_rows(
            db_path,
            "SELECT status FROM documents WHERE job_id=? ORDER BY seq",
            (job_id,),
        )]
        check(statuses == ["succeeded", "succeeded",
                           "processing", "processing", "pending", "pending"],
              f"恰好前 2 篇结算提交、同批其余仍 processing（实际 {statuses}）")

        proc2 = spawn_server(db_path, port2, log)
        http2 = Http(f"http://127.0.0.1:{port2}")
        health = http2.wait_health()
        check(health["stale_reset_on_startup"]["reset_documents"] == 2,
              f"2 篇孤儿 processing 重置 pending：{health['stale_reset_on_startup']}")
        code, body = http2.post(f"/jobs/{job_id}/resume")
        check(code == 200 and body["started"] is True, f"续跑启动：{body}")
        job = http2.wait_terminal(job_id)
        check(job["status"] == "completed" and job["counts"]["succeeded"] == 6,
              f"6 篇全部完成（实际 {job['status']} {job['counts']}）")

        per_seq: dict[int, int] = {}
        for r in http2.get(f"/jobs/{job_id}/dispatches")["dispatches"]:
            per_seq[r["seq"]] = per_seq.get(r["seq"], 0) + 1
        check(per_seq.get(0) == 1 and per_seq.get(1) == 1,
              f"已提交的前 2 篇没有重新派发（{per_seq}）")
        check(per_seq.get(2) == 2 and per_seq.get(3) == 2,
              f"孤儿 2 篇安全重派一次（{per_seq}）")
        check(per_seq.get(4) == 1 and per_seq.get(5) == 1,
              f"未认领的 2 篇正常派发一次（{per_seq}）")
    finally:
        if proc.poll() is None:
            hard_kill(proc)
        if proc2 is not None and proc2.poll() is None:
            hard_kill(proc2)
        log.close()


def main() -> int:
    workdir = Path(tempfile.mkdtemp(prefix="cls-crash-selftest-"))
    print(f"{INFO}工作目录：{workdir}")
    failures: list[str] = []
    for fn in (
        scenario_oom_pre_commit,
        scenario_oom_after_commit,
        scenario_all_terminal,
        scenario_half_marks,
    ):
        try:
            fn(workdir)
        except Exception as exc:  # noqa: BLE001
            failures.append(f"{fn.__name__}: {exc}")
            print(f"{FAIL} [{fn.__name__}] {exc}")

    print("\n============ 崩溃恢复自测总结 ============")
    if failures:
        for f in failures:
            print(f"{FAIL} {f}")
        print(f"{INFO}日志/数据库保留在 {workdir}")
        return 1
    print("全部真实杀进程场景通过：缩批事务原子性、批大小恢复、"
          "全终态愈合、半结算续跑、重复 resume 零新增派发。")
    print(f"{INFO}日志/数据库保留在 {workdir}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
