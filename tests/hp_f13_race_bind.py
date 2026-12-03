"""hivepress-13 争用失败测（race_bind）：跨群绑定令牌。

开摇蜜场次的绑定写口必须持有按蜂群串行化的非重入严格令牌；
落败一方不得写入本场次正式关系，只留 lost 痕迹；
携带他群继箱的请求即便撞入争用窗口，也不得留下任何正式链接。

并发用例让每个线程持有独立 sqlite 连接，模拟真实多请求各自持连接，
争用由 bind:colony 严格令牌与库写锁共同裁决。
"""
from __future__ import annotations

import threading
from datetime import datetime, timedelta

import pytest
from fastapi import HTTPException

from backend import colony_flow, extract_flow, humid_stub, identity, mutex, store


def _prep(client, auth):
    assert (
        client.patch(
            "/api/stubs/humid",
            headers=auth,
            json={"linked": True, "last_rh": 52},
        ).status_code
        == 200
    )
    assert client.post("/api/colonies/1/lock", headers=auth).status_code == 200


def _raw(client):
    import sqlite3

    import app as app_mod

    path = app_mod._CONN.execute("PRAGMA database_list").fetchone()[2]
    c = sqlite3.connect(path)
    c.row_factory = sqlite3.Row
    return c


def test_loser_with_foreign_super_writes_no_formal_relation(client, auth):
    """确定性争用（API 层）：令牌已被占，合法本群继箱开场落败（409），正式关系零增。"""
    _prep(client, auth)
    got = client.post(
        "/api/mutex/acquire", headers=auth, json={"lock_name": "bind:colony:1"}
    )
    assert got.status_code == 200, got.text

    r = client.post(
        "/api/sessions",
        headers=auth,
        json={
            "session_code": "EX-F13-RACE-LOST",
            "colony_id": 1,
            "super_ids": [1],
            "note": "败方",
        },
    )
    assert r.status_code == 409, r.text

    sessions = client.get("/api/sessions", headers=auth).json()
    assert all(s["session_code"] != "EX-F13-RACE-LOST" for s in sessions)
    mx = client.get("/api/mutex", headers=auth).json()
    lost = [
        t
        for t in mx["traces"]
        if t["lock_name"] == "bind:colony:1" and t["outcome"] == "lost"
    ]
    assert lost, "败方必须留下 lost 争用痕迹"

    # 携他群继箱者：归属闸先拒（400），同样零正式关系
    cross = client.post(
        "/api/sessions",
        headers=auth,
        json={
            "session_code": "EX-F13-RACE-CROSS",
            "colony_id": 1,
            "super_ids": [3],
            "note": "他群败方",
        },
    )
    assert cross.status_code == 400
    assert all(s["session_code"] != "EX-F13-RACE-CROSS" for s in sessions)

    assert (
        client.post(
            "/api/mutex/release", headers=auth, json={"lock_name": "bind:colony:1"}
        ).status_code
        == 200
    )
    ok = client.post(
        "/api/sessions",
        headers=auth,
        json={
            "session_code": "EX-F13-RACE-WON",
            "colony_id": 1,
            "super_ids": [1],
            "note": "胜方",
        },
    )
    assert ok.status_code == 200, ok.text
    conn = _raw(client)
    assert conn.execute(
        "SELECT COUNT(*) AS n FROM session_super_links WHERE super_id=3"
    ).fetchone()["n"] == 0
    conn.close()


@pytest.fixture()
def race_db_path(tmp_path):
    """建库种子并返回路径；并发线程各自打开独立连接。"""
    setup = store.bootstrap(tmp_path / "race_f13.db")
    setup.execute("PRAGMA busy_timeout=5000")
    identity.ensure_demo_staff(setup)
    humid_stub.patch_state(setup, True, 52.0, "keeper")
    colony_flow.lock_colony(setup, 1, "keeper")
    setup.commit()
    setup.close()
    return tmp_path / "race_f13.db"


def _open_conn(path):
    from pathlib import Path

    return store.open_db(Path(path))


def test_strict_token_serializes_two_connections(race_db_path):
    """严格令牌直测：胜方持锁临界区内，独立连接的败方必然 409 且只留 lost 痕迹。"""
    lock = "bind:colony:1"
    winner = _open_conn(race_db_path)
    loser = _open_conn(race_db_path)

    mutex.strict_acquire(winner, lock, "keeper-A")  # 胜方持锁
    holder = store.fetchone(winner, "SELECT * FROM mutex_holders WHERE lock_name=?", (lock,))
    assert holder["holder"] == "keeper-A"

    # 胜方仍在临界区（未释放），败方独立连接抢锁必须落败
    with pytest.raises(HTTPException) as ei:
        mutex.strict_acquire(loser, lock, "keeper-B")
    assert ei.value.status_code == 409

    traces = store.fetchall(
        loser,
        "SELECT actor, outcome FROM mutex_traces WHERE lock_name=? ORDER BY id",
        (lock,),
    )
    assert [t["outcome"] for t in traces] == ["won", "lost"]
    # 败方不得顶掉胜方
    holder2 = store.fetchone(loser, "SELECT * FROM mutex_holders WHERE lock_name=?", (lock,))
    assert holder2["holder"] == "keeper-A"
    assert holder2["generation"] == holder["generation"]

    mutex.release(winner, lock, "keeper-A")
    # 释放后败方才可取锁
    got = mutex.strict_acquire(loser, lock, "keeper-B")
    assert got["holder"] == "keeper-B"
    mutex.release(loser, lock, "keeper-B")
    winner.close()
    loser.close()


def test_concurrent_double_request_never_double_binds(race_db_path):
    """真实并发双请求（各持独立连接）：自由时序下绝不出现双重正式绑定。

    临界区极短，两请求可能同刻撞锁（一胜一 409），也可能在时间上错开各自串行
    成功——后者本就是合法串行。两种时序共同的硬不变量是：正式绑定数 ≤ 在场请求
    实际持锁成功数，且同一蜂群不产生交叠的正式关系，败方零正式写入。
    同刻争用的确定性 409 由 test_strict_token_serializes_two_connections 覆盖。
    """
    ready = threading.Barrier(2)
    outcomes: list[dict] = []
    out_lock = threading.Lock()

    def worker(session_code: str, super_ids: list[int]):
        conn = _open_conn(race_db_path)
        ready.wait()
        try:
            row = extract_flow.open_session(
                conn,
                session_code=session_code,
                colony_id=1,
                super_ids=super_ids,
                note="并发",
                actor=f"keeper-{session_code}",
            )
            with out_lock:
                outcomes.append({"ok": True, "id": row["id"], "sid": row["id"]})
        except HTTPException as e:
            with out_lock:
                outcomes.append(
                    {"ok": False, "status": e.status_code, "detail": str(e.detail)}
                )
        finally:
            conn.close()

    t1 = threading.Thread(target=worker, args=("EX-F13-THREAD-A", [1]))
    t2 = threading.Thread(target=worker, args=("EX-F13-THREAD-B", [2]))
    t1.start()
    t2.start()
    t1.join()
    t2.join()

    assert len(outcomes) == 2
    winners = [o for o in outcomes if o["ok"]]
    losers = [o for o in outcomes if not o["ok"]]
    assert all(o["status"] == 409 for o in losers)
    # 核心不变量：成功的正式场次互不相同、无重复绑定
    assert len({o["sid"] for o in winners}) == len(winners)

    check = _open_conn(race_db_path)
    sessions = store.fetchall(check, "SELECT * FROM extract_sessions")
    links = store.fetchall(check, "SELECT * FROM session_super_links")
    # 正式关系数严格等于持锁成功数，败方（若有）零正式写入
    assert len(sessions) == len(winners)
    assert len(links) == len(winners)
    # 每个正式场次只挂自己请求的继箱，无跨请求串味
    for w in winners:
        own_links = store.fetchall(
            check, "SELECT super_id FROM session_super_links WHERE session_id=?", (w["sid"],)
        )
        assert len(own_links) == 1
        assert own_links[0]["super_id"] in (1, 2)
    check.close()


def test_concurrent_foreign_super_never_reaches_formal_links(race_db_path):
    """并发中携他群继箱者被归属闸拒写，他群继箱绝不进入本场次正式关系。"""
    ready = threading.Barrier(2)
    outcomes: list[dict] = []
    out_lock = threading.Lock()

    def worker(session_code: str, super_ids: list[int]):
        conn = _open_conn(race_db_path)
        ready.wait()
        try:
            row = extract_flow.open_session(
                conn,
                session_code=session_code,
                colony_id=1,
                super_ids=super_ids,
                note="并发跨群",
                actor=f"keeper-{session_code}",
            )
            with out_lock:
                outcomes.append({"ok": True, "id": row["id"]})
        except Exception as e:
            with out_lock:
                outcomes.append({"ok": False, "err": type(e).__name__})
        finally:
            conn.close()

    t1 = threading.Thread(target=worker, args=("EX-F13-FOREIGN-A", [1]))
    t2 = threading.Thread(target=worker, args=("EX-F13-FOREIGN-B", [3]))
    t1.start()
    t2.start()
    t1.join()
    t2.join()

    check = _open_conn(race_db_path)
    assert store.fetchall(check, "SELECT * FROM session_super_links WHERE super_id=3") == []
    s3 = store.fetchone(check, "SELECT status FROM supers WHERE id=3")
    assert s3["status"] == "在箱"
    codes = [
        r["session_code"]
        for r in store.fetchall(check, "SELECT session_code FROM extract_sessions")
    ]
    assert "EX-F13-FOREIGN-B" not in codes
    assert len(codes) <= 1
    check.close()
