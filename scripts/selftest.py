#!/usr/bin/env python3
"""自检：直接调用恢复逻辑，覆盖两类样例 + 退回与无共同提交路径。

用法：python3 scripts/selftest.py
依赖：已执行 samples/make_samples.py 生成样例。
"""
from __future__ import annotations

import sqlite3
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "app"))
sys.path.insert(0, str(ROOT / "samples"))

from wal import recover  # noqa: E402
import make_samples  # noqa: E402

OUT = ROOT / "samples" / "out"
FAILURES = []


def check(name: str, cond: bool, detail: str = "") -> None:
    print(f"  [{'PASS' if cond else 'FAIL'}] {name}" + (f" —— {detail}" if detail else ""))
    if not cond:
        FAILURES.append(name)


def query_db(path: Path, sql: str):
    conn = sqlite3.connect(path)
    try:
        return conn.execute(sql).fetchall()
    finally:
        conn.close()


def expect_common_state(out: Path) -> None:
    """两个样例都应恢复到 T2 提交后的状态。"""
    check("T2 调光已生效（id 5-9 亮度 65）",
          query_db(out, "SELECT COUNT(*) FROM cues WHERE id BETWEEN 5 AND 9 AND brightness=65")[0][0] == 5)
    check("T3 未回放（id>=13 亮度仍为 40）",
          query_db(out, "SELECT COUNT(*) FROM cues WHERE id>=13 AND brightness=40")[0][0] == 300)
    check("T2 插入的 12.5 提示存在",
          query_db(out, "SELECT COUNT(*) FROM cues WHERE cue_no='12.5'")[0][0] == 1)
    check("分岔/截断后的提示未混入（无 900/901/FINAL）",
          query_db(out, "SELECT COUNT(*) FROM cues WHERE cue_no IN ('900','901','FINAL')")[0][0] == 0)
    check("总行数 313", query_db(out, "SELECT COUNT(*) FROM cues")[0][0] == 313)
    check("产物为 delete 日志模式（独立单文件）",
          query_db(out, "PRAGMA journal_mode")[0][0] == "delete")
    check("integrity_check ok",
          query_db(out, "PRAGMA integrity_check")[0][0] == "ok")


def main() -> int:
    tmp = Path(tempfile.mkdtemp(prefix="selftest-"))

    print("== 场景 1：事务中途分岔 ==")
    r = recover(OUT / "divergent/main.db", OUT / "divergent/wal_a.wal",
                OUT / "divergent/wal_b.wal", tmp / "r1.sqlite")
    for m in r["messages"]:
        print("  |", m)
    check("状态 recovered", r["status"] == "recovered")
    check("恢复到提交帧 10", r["recovered_commit_frame"] == 10)
    check("分歧帧 11", r["divergence_frame"] == 11)
    check("首个问题位置在 11", r["first_issue"]["frame"] == 11)
    expect_common_state(tmp / "r1.sqlite")

    print("== 场景 2：单边截断 ==")
    r = recover(OUT / "truncated/main.db", OUT / "truncated/wal_a.wal",
                OUT / "truncated/wal_b.wal", tmp / "r2.sqlite")
    for m in r["messages"]:
        print("  |", m)
    check("状态 recovered", r["status"] == "recovered")
    check("恢复到提交帧 10", r["recovered_commit_frame"] == 10)
    check("无分歧帧", r["divergence_frame"] is None)
    check("首个问题位置在 12（B 不完整帧）", r["first_issue"]["frame"] == 12)
    expect_common_state(tmp / "r2.sqlite")

    print("== 场景 3：日志头不兼容（跨轮次混投）应退回 ==")
    r = recover(OUT / "divergent/main.db", OUT / "divergent/wal_a.wal",
                OUT / "truncated/wal_a.wal", tmp / "r3.sqlite")
    for m in r["messages"]:
        print("  |", m)
    check("状态 rejected", r["status"] == "rejected")
    check("不产生下载", r["download"] is False and not (tmp / "r3.sqlite").exists())

    print("== 场景 4：无共同提交，交付主库原状态 ==")
    base = tmp / "base.db"
    make_samples.make_base(base)
    wal_x = make_samples.run_txns(base, tmp / "_x.db",
                                  [[("UPDATE cues SET brightness=55 WHERE id=1", ())]])
    wal_y = make_samples.run_txns(base, tmp / "_y.db",
                                  [[("UPDATE cues SET brightness=77 WHERE id=2", ())]])
    import make_samples as ms
    rx = ms.parse_wal(wal_x, "X")
    wal_y = ms.normalize_round(wal_y, rx.header.ckpt_seq, rx.header.salt1, rx.header.salt2)
    (tmp / "x.wal").write_bytes(wal_x)
    (tmp / "y.wal").write_bytes(wal_y)
    r = recover(base, tmp / "x.wal", tmp / "y.wal", tmp / "r4.sqlite")
    for m in r["messages"]:
        print("  |", m)
    check("状态 no_common_commit", r["status"] == "no_common_commit")
    check("首帧即分歧", r["divergence_frame"] == 1)
    check("主库原状态（id=1 亮度仍 40）",
          query_db(tmp / "r4.sqlite", "SELECT brightness FROM cues WHERE id=1")[0][0] == 40)
    check("产物仍可下载", r["download"] is True)

    print("== 场景 5：坏帧（篡改 A 第 8 帧内容）==")
    raw = bytearray((OUT / "truncated/wal_a.wal").read_bytes())
    ps = 4096
    off = 32 + 7 * (24 + ps) + 24  # 第 8 帧页数据首字节
    raw[off] ^= 0xFF
    (tmp / "bad.wal").write_bytes(bytes(raw))
    r = recover(OUT / "truncated/main.db", tmp / "bad.wal",
                OUT / "truncated/wal_a.wal", tmp / "r5.sqlite")
    for m in [m for m in r["messages"]]:
        print("  |", m)
    check("A 第 8 帧坏帧", r["wals"][0]["stop_reason"] == "校验和不匹配"
          and r["wals"][0]["stop_frame"] == 8)
    check("只回放到共同前缀内的提交帧 6", r["recovered_commit_frame"] == 6)
    check("T2 未回放（id 5 亮度仍 40）",
          query_db(tmp / "r5.sqlite", "SELECT brightness FROM cues WHERE id=5")[0][0] == 40)

    print()
    if FAILURES:
        print(f"自检失败 {len(FAILURES)} 项：{FAILURES}")
        return 1
    print("自检全部通过")
    return 0


if __name__ == "__main__":
    sys.exit(main())
