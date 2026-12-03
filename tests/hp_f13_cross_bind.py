"""hivepress-13 失败测甲（cross_bind）：他群继箱禁绑定本场次。

口径钉死甲写法——群归属校验与场次绑定同事务：
跨群拒写时，extract_sessions / session_super_links / supers 状态均不得留下
任何正式新行（含连接内未落盘的孤儿行），正式绑定零增；同群合法绑定仍须整笔成功。
"""
from __future__ import annotations

import sqlite3


def _prep(client, auth):
    assert (
        client.patch(
            "/api/stubs/humid",
            headers=auth,
            json={"linked": True, "last_rh": 52},
        ).status_code
        == 200
    )
    # 种子 colony 1（H-东-01）未锁，先锁群势获得开场资格
    assert client.post("/api/colonies/1/lock", headers=auth).status_code == 200


def _raw(client) -> sqlite3.Connection:
    import app as app_mod

    path = app_mod._CONN.execute("PRAGMA database_list").fetchone()[2]
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    return conn


def _flush(client):
    """触发一次后续写提交，使连接内未落盘的孤儿正式行显形落盘。"""
    client.patch(
        "/api/stubs/humid",
        headers=_auth(client),
        json={"linked": True, "last_rh": 53},
    )


def _auth(client):
    r = client.post("/api/login", json={"login_name": "keeper", "password": "hive-demo"})
    return {"Authorization": f"Bearer {r.json()['token']}"}


def _formal_counts(conn) -> dict:
    return {
        "sessions": conn.execute("SELECT COUNT(*) AS n FROM extract_sessions").fetchone()["n"],
        "links": conn.execute("SELECT COUNT(*) AS n FROM session_super_links").fetchone()["n"],
        "extracting": conn.execute(
            "SELECT COUNT(*) AS n FROM supers WHERE status='摇取中'"
        ).fetchone()["n"],
    }


def test_fixture_cross_colony_super_binding_still_succeeds(client, auth):
    """复现事故夹具：他群继箱绑入本场次仍成功（正式绑定零增口径）。"""
    _prep(client, auth)
    conn = _raw(client)
    before = _formal_counts(conn)

    # 本群 colony 1 的场次，却塞进 colony 2 的继箱 S-02A（id=3）
    r = client.post(
        "/api/sessions",
        headers=auth,
        json={
            "session_code": "EX-F13-CROSS",
            "colony_id": 1,
            "super_ids": [3],
            "note": "他群继箱混入",
        },
    )
    assert r.status_code == 400, r.text
    assert "不属于该蜂群" in r.json()["detail"]

    # 先查连接内是否已残留未落盘孤儿场次行
    pending = conn.execute(
        "SELECT COUNT(*) AS n FROM extract_sessions WHERE session_code='EX-F13-CROSS'"
    ).fetchone()["n"]
    assert pending == 0, "拒写后连接内仍残留未落盘的孤儿场次正式行"

    # 再冲刷提交，确认正式关系依旧零增
    _flush(client)
    after = _formal_counts(conn)
    assert after == before, f"跨群拒写后正式关系发生变化：{before} -> {after}"
    conn.close()


def test_cross_binding_is_atomic_with_partial_own_supers(client, auth):
    """同群继箱在前、他群继箱在后：拒写须整笔回滚，不得留下半笔正式关系。"""
    _prep(client, auth)
    conn = _raw(client)
    before = _formal_counts(conn)

    r = client.post(
        "/api/sessions",
        headers=auth,
        json={
            "session_code": "EX-F13-MIX",
            "colony_id": 1,
            "super_ids": [1, 3],  # S-01A 本群，S-02A 他群
            "note": "混合归属",
        },
    )
    assert r.status_code == 400, r.text

    _flush(client)
    after = _formal_counts(conn)
    assert after == before, f"半笔写入未回滚：{before} -> {after}"
    # 本群继箱也不得被提前翻成摇取中
    own = conn.execute("SELECT status FROM supers WHERE id=1").fetchone()
    assert own["status"] == "在箱"
    conn.close()


def test_unknown_super_leaves_no_formal_row(client, auth):
    """不存在的继箱同样拒写且正式绑定零增。"""
    _prep(client, auth)
    conn = _raw(client)
    before = _formal_counts(conn)

    r = client.post(
        "/api/sessions",
        headers=auth,
        json={
            "session_code": "EX-F13-GHOST",
            "colony_id": 1,
            "super_ids": [999],
            "note": "幽灵继箱",
        },
    )
    assert r.status_code == 400, r.text
    _flush(client)
    assert _formal_counts(conn) == before
    conn.close()


def test_same_colony_binding_still_commits(client, auth):
    """甲写法不得误伤：同群继箱合法绑定须整笔成功并落正式链接。"""
    _prep(client, auth)
    r = client.post(
        "/api/sessions",
        headers=auth,
        json={
            "session_code": "EX-F13-OWN",
            "colony_id": 1,
            "super_ids": [1, 2],
            "note": "本群双继箱",
        },
    )
    assert r.status_code == 200, r.text
    sid = r.json()["id"]

    detail = client.get(f"/api/sessions/{sid}", headers=auth).json()
    assert {lk["super_id"] for lk in detail["links"]} == {1, 2}
    conn = _raw(client)
    assert conn.execute(
        "SELECT COUNT(*) AS n FROM session_super_links WHERE session_id=?", (sid,)
    ).fetchone()["n"] == 2
    assert conn.execute(
        "SELECT status FROM supers WHERE id=1"
    ).fetchone()["status"] == "摇取中"
    conn.close()


def test_rejection_keeps_audit_only_without_formal_binding(client, auth):
    """跨群拒写只允许留审计痕迹，不得出现成功的 extract.open 正式事件。"""
    _prep(client, auth)
    r = client.post(
        "/api/sessions",
        headers=auth,
        json={
            "session_code": "EX-F13-AUDIT",
            "colony_id": 1,
            "super_ids": [3],
            "note": "审计留痕",
        },
    )
    assert r.status_code == 400
    _flush(client)
    journal = client.get("/api/journal?limit=50", headers=auth).json()
    opens = [
        j
        for j in journal
        if j["verb"] == "extract.open" and "EX-F13-AUDIT" in j["payload"]
    ]
    assert opens == []
    conn = _raw(client)
    assert _formal_counts(conn)["sessions"] == 0
    conn.close()
