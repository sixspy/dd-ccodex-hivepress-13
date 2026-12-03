"""hivepress-13 失败测乙（mirage_bind）：跨群绑定假绿分治。

两条假绿红线分属不同服务，各自见红后才准改：
1. 摇蜜场次服务：被拒的他群绑定不得在场次页映成本群假绿（无幻影场次、
   无外群继箱混进本群继箱匣）。
2. 蜂群群势服务：被他群场次翻动过的继箱不得继续计入本群在箱群势/估蜜，
   yard_board 只认在箱继箱。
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
    assert client.post("/api/colonies/1/lock", headers=auth).status_code == 200


def _raw(client) -> sqlite3.Connection:
    import app as app_mod

    path = app_mod._CONN.execute("PRAGMA database_list").fetchone()[2]
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    return conn


def test_session_page_must_not_mirror_foreign_super_as_local(client, auth):
    """摇蜜场次页假绿：他群继箱拒绑后，本群场次列表不得出现幻影场次。"""
    _prep(client, auth)

    bad = client.post(
        "/api/sessions",
        headers=auth,
        json={
            "session_code": "EX-F13-MIRAGE",
            "colony_id": 1,
            "super_ids": [3],  # colony 2 的 S-02A
            "note": "假绿来源",
        },
    )
    assert bad.status_code == 400

    # 场次页数据源：列表不得把被拒绑定映成本群假绿场次
    sessions = client.get("/api/sessions", headers=auth).json()
    assert all(s["session_code"] != "EX-F13-MIRAGE" for s in sessions)

    # 本群继箱匣只许出现 colony 1 自己的继箱，他群继箱不得混入
    own_supers = client.get("/api/supers?colony_id=1", headers=auth).json()
    assert {s["id"] for s in own_supers} == {1, 2}
    assert all(s["colony_id"] == 1 for s in own_supers)

    conn = _raw(client)
    row = conn.execute(
        "SELECT COUNT(*) AS n FROM extract_sessions WHERE session_code='EX-F13-MIRAGE'"
    ).fetchone()
    assert row["n"] == 0
    conn.close()


def test_rejected_binding_never_flips_foreign_super_status(client, auth):
    """他群继箱在拒绑后必须保持在箱，不得被翻成摇取中形成假绿。"""
    _prep(client, auth)
    bad = client.post(
        "/api/sessions",
        headers=auth,
        json={
            "session_code": "EX-F13-FOREIGN",
            "colony_id": 1,
            "super_ids": [3],
            "note": "",
        },
    )
    assert bad.status_code == 400

    foreign = client.get("/api/supers?colony_id=2", headers=auth).json()
    s3 = next(s for s in foreign if s["id"] == 3)
    assert s3["status"] == "在箱"


def test_yard_board_counts_only_in_box_supers(client, auth):
    """群势假绿（另一服务）：合法摇取中的继箱不得继续计入在箱群势/估蜜。"""
    _prep(client, auth)
    # 先开一个合法同群场次，把本群继箱 S-01A 翻成摇取中
    ok = client.post(
        "/api/sessions",
        headers=auth,
        json={
            "session_code": "EX-F13-YARD",
            "colony_id": 1,
            "super_ids": [1],
            "note": "",
        },
    )
    assert ok.status_code == 200, ok.text

    dash = client.get("/api/dashboard", headers=auth).json()
    yard = dash["yard"]
    # 种子在箱估蜜合计 12.5+9+18+15.5=55；S-01A（12.5）摇取中后，在箱口径须剔除
    assert "in_box_super_count" in yard
    assert yard["in_box_super_count"] == 3
    assert abs(yard["in_box_nectar_est_kg"] - 42.5) < 1e-6
    # 在箱口径不得把摇取中继箱算成在箱群势
    assert yard["in_box_nectar_est_kg"] < yard["nectar_est_kg"]
