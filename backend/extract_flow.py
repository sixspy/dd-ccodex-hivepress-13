"""摇蜜场次。"""
from __future__ import annotations

from datetime import datetime, timezone

from fastapi import HTTPException

from backend import colony_flow, humid_stub, mutex, store
from backend.policy import PolicyError, assert_colony_locked


def list_sessions(conn) -> list[dict]:
    rows = store.fetchall(
        conn,
        """
        SELECT s.*, c.hive_code
        FROM extract_sessions s
        JOIN colonies c ON c.id=s.colony_id
        ORDER BY s.id DESC
        """,
    )
    # 附本场次实际绑定继箱号，便于场次页核对继箱归属，杜绝他群映本群假绿
    for row in rows:
        links = store.fetchall(
            conn,
            """
            SELECT s.super_code, s.colony_id AS super_colony_id
            FROM session_super_links l
            JOIN supers s ON s.id=l.super_id
            WHERE l.session_id=?
            """,
            (row["id"],),
        )
        row["super_codes"] = [lk["super_code"] for lk in links]
        row["foreign_super_codes"] = [
            lk["super_code"] for lk in links if lk["super_colony_id"] != row["colony_id"]
        ]
    return rows


def get_session(conn, session_id: int) -> dict | None:
    return store.fetchone(
        conn,
        """
        SELECT s.*, c.hive_code, c.locked AS colony_locked
        FROM extract_sessions s
        JOIN colonies c ON c.id=s.colony_id
        WHERE s.id=?
        """,
        (session_id,),
    )


def open_session(
    conn,
    *,
    session_code: str,
    colony_id: int,
    super_ids: list[int],
    note: str,
    actor: str,
) -> dict:
    colony = store.fetchone(conn, "SELECT * FROM colonies WHERE id=?", (colony_id,))
    if not colony:
        raise LookupError("蜂群不存在")
    assert_colony_locked(colony)
    if not humid_stub.is_linked(conn):
        raise PolicyError("蜂箱湿度计空桩未接通，禁止开摇蜜场次")
    if store.fetchone(
        conn, "SELECT id FROM extract_sessions WHERE session_code=?", (session_code,)
    ):
        raise PolicyError("场次号已存在")

    # 甲写法：群归属校验先于任何正式写入。全部继箱须归属本场次蜂群，
    # 任一他群/不存在继箱都在写库前拒写，正式绑定此时零新行。
    owned: list[dict] = [
        colony_flow.assert_super_belongs_to_colony(conn, sid, colony_id)
        for sid in super_ids
    ]

    # 绑定令牌：按蜂群串行化绑定写口（非重入，同账号并发也落败），败方不得写正式关系
    lock_name = f"bind:colony:{colony_id}"
    try:
        mutex.strict_acquire(conn, lock_name, actor)
    except HTTPException:
        # 抢锁落败：只允许落 lost 痕迹，任何潜在未完成事务一律回滚，正式关系零写入
        conn.rollback()
        raise
    now = datetime.now(timezone.utc).isoformat()
    try:
        mutex.require_holder(conn, lock_name, actor)
        try:
            # 持锁后再钉一次归属（TOCTOU），随后同事务落正式行
            cur = conn.execute(
                """INSERT INTO extract_sessions(
                     session_code, colony_id, status, closed, operator, note, created_at
                   ) VALUES (?, ?, '进行中', 0, ?, ?, ?)""",
                (session_code, colony_id, actor, note, now),
            )
            sid = cur.lastrowid
            for sp in owned:
                colony_flow.assert_super_belongs_to_colony(conn, sp["id"], colony_id)
                conn.execute(
                    """INSERT INTO session_super_links(session_id, super_id, frames_taken)
                       VALUES (?,?,?)""",
                    (sid, sp["id"], sp["frame_count"]),
                )
                colony_flow.mark_super_extracting(conn, sp["id"], colony_id, now)
            store.write_journal(
                conn,
                actor,
                "extract.open",
                f"session:{sid}",
                {"session_code": session_code, "supers": super_ids},
            )
            conn.commit()
        except Exception:
            # 跨群/任何写库异常：整笔回滚，正式场次行与正式链接行零残留
            conn.rollback()
            raise
    finally:
        mutex.release(conn, lock_name, actor)
    return get_session(conn, sid)


def close_session(conn, session_id: int, actor: str) -> dict:
    row = get_session(conn, session_id)
    if not row:
        raise LookupError("场次不存在")
    if row["closed"]:
        raise PolicyError("场次已结场")
    now = datetime.now(timezone.utc).isoformat()
    conn.execute(
        "UPDATE extract_sessions SET closed=1, closed_at=?, status='已结场' WHERE id=?",
        (now, session_id),
    )
    links = store.fetchall(
        conn, "SELECT * FROM session_super_links WHERE session_id=?", (session_id,)
    )
    for lk in links:
        conn.execute(
            "UPDATE supers SET status='待归箱', updated_at=? WHERE id=?",
            (now, lk["super_id"]),
        )
    store.write_journal(conn, actor, "extract.close", f"session:{session_id}", {})
    conn.commit()
    return get_session(conn, session_id)


def session_links(conn, session_id: int) -> list[dict]:
    return store.fetchall(
        conn,
        """
        SELECT l.*, s.super_code, s.nectar_est_kg
        FROM session_super_links l
        JOIN supers s ON s.id=l.super_id
        WHERE l.session_id=?
        """,
        (session_id,),
    )


def session_board(conn) -> dict:
    rows = list_sessions(conn)
    open_n = sum(1 for r in rows if not r["closed"])
    closed_n = sum(1 for r in rows if r["closed"])
    return {"open_sessions": open_n, "closed_sessions": closed_n, "total": len(rows)}
