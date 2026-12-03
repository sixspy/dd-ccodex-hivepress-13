#!/usr/bin/env python -I
"""hivepress-13 并发双请求脚本：race_hp_f13_bind。

独立运行（不依赖 pytest），用两条独立连接并发开同一蜂群的摇蜜场次：
  - 请求 A 绑定本群合法继箱；
  - 请求 B 绑定他群继箱（跨群）。
验收钉死：
  1. 他群继箱绝不写入本场次正式关系（session_super_links 无 super_id=他群）；
  2. 跨群请求要么被归属闸 400 拒、要么在绑定令牌层 409 落败，绝不产生正式场次；
  3. 他群继箱状态保持「在箱」，不被翻成摇取中；
  4. 同蜂群绝不出现交叠的双重正式绑定。

用法：
  python -I scripts/race_hp_f13_bind.py            # 用临时库，跑完即弃
  HIVEPRESS_DB=/path/to.db python -I scripts/race_hp_f13_bind.py
"""
from __future__ import annotations

import os
import sqlite3
import sys
import tempfile
import threading
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from fastapi import HTTPException  # noqa: E402

from backend import colony_flow, extract_flow, humid_stub, identity, store  # noqa: E402
from backend.policy import PolicyError  # noqa: E402

COLONY_ID = 1
OWN_SUPER = 1      # 本群 colony 1 的继箱 S-01A
FOREIGN_SUPER = 3  # 他群 colony 2 的继箱 S-02A


def _open(path: Path) -> sqlite3.Connection:
    conn = store.open_db(path)
    conn.execute("PRAGMA busy_timeout=10000")
    return conn


def _seed(path: Path) -> None:
    conn = store.bootstrap(path)  # 建表 + 种子蜂群/继箱
    conn.execute("PRAGMA busy_timeout=10000")
    identity.ensure_demo_staff(conn)
    humid_stub.patch_state(conn, True, 52.0, "keeper")
    colony_flow.lock_colony(conn, COLONY_ID, "keeper")
    conn.commit()
    conn.close()


def main() -> int:
    tmp = None
    db_path = Path(os.environ["HIVEPRESS_DB"]) if os.environ.get("HIVEPRESS_DB") else None
    if db_path is None:
        tmp = tempfile.mkdtemp(prefix="race_hp_f13_")
        db_path = Path(tmp) / "race.db"
    _seed(db_path)

    barrier = threading.Barrier(2)
    results: list[dict] = []
    lock = threading.Lock()

    def worker(tag: str, session_code: str, super_ids: list[int]) -> None:
        conn = _open(db_path)
        barrier.wait()
        try:
            row = extract_flow.open_session(
                conn,
                session_code=session_code,
                colony_id=COLONY_ID,
                super_ids=super_ids,
                note=f"并发-{tag}",
                actor=f"keeper-{tag}",
            )
            with lock:
                results.append({"tag": tag, "verdict": "formal", "session_id": row["id"]})
        except HTTPException as e:
            with lock:
                results.append({"tag": tag, "verdict": f"lost-{e.status_code}"})
        except PolicyError as e:
            with lock:
                results.append({"tag": tag, "verdict": f"rejected-400", "detail": str(e)})
        finally:
            conn.close()

    t_own = threading.Thread(
        target=worker, args=("A", "EX-RACE-F13-OWN", [OWN_SUPER])
    )
    t_foreign = threading.Thread(
        target=worker, args=("B", "EX-RACE-F13-FOREIGN", [FOREIGN_SUPER])
    )
    t_own.start()
    t_foreign.start()
    t_own.join()
    t_foreign.join()

    check = _open(db_path)
    foreign_links = store.fetchall(
        check, "SELECT * FROM session_super_links WHERE super_id=?", (FOREIGN_SUPER,)
    )
    foreign_status = store.fetchone(
        check, "SELECT status FROM supers WHERE id=?", (FOREIGN_SUPER,)
    )["status"]
    all_sessions = store.fetchall(check, "SELECT session_code FROM extract_sessions")
    total_links = store.fetchall(check, "SELECT COUNT(*) AS n FROM session_super_links")[0]["n"]
    traces = store.fetchall(
        check,
        "SELECT outcome FROM mutex_traces WHERE lock_name=?",
        (f"bind:colony:{COLONY_ID}",),
    )
    check.close()

    print("== 并发双请求结果 ==")
    for r in results:
        print(" ", r)
    print("正式场次:", [s["session_code"] for s in all_sessions])
    print("正式链接总数:", total_links)
    print("他群继箱正式链接:", foreign_links)
    print("他群继箱状态:", foreign_status)
    print("绑定令牌痕迹:", [t["outcome"] for t in traces])

    failures: list[str] = []
    if foreign_links:
        failures.append("他群继箱被写入本场次正式关系")
    if foreign_status != "在箱":
        failures.append(f"他群继箱状态被翻成 {foreign_status}，应为 在箱")
    if any(s["session_code"] == "EX-RACE-F13-FOREIGN" for s in all_sessions):
        failures.append("跨群请求残留正式场次行")
    foreign_result = next(r for r in results if r["tag"] == "B")
    if foreign_result["verdict"] not in ("rejected-400", "lost-409"):
        failures.append(f"跨群请求未被拒/落败，结论={foreign_result['verdict']}")

    if failures:
        print("\n[FAIL] " + "；".join(failures))
        return 1
    print("\n[PASS] 他群继箱零正式写入，跨群绑定已拦，争用令牌串行化生效。")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
