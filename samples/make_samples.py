#!/usr/bin/env python3
"""生成恢复台样例数据：

  out/divergent/  事务中途分岔：两台值班机前两个事务一致，第三个事务
                  （多页批量调光）在中途产生不同页内容，之后各自提交。
  out/truncated/  单边截断：两边日志本应相同，B 机 WAL 在第三个事务
                  中途被截断（尾部半个帧）。

每个目录含 main.db（同一检查点的主库备份）、wal_a.wal、wal_b.wal。
"""
from __future__ import annotations

import shutil
import sqlite3
import struct
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "app"))
from wal import WAL_HEADER_SIZE, FRAME_HEADER_SIZE, _cksum, parse_wal  # noqa: E402

OUT = Path(__file__).resolve().parent / "out"


def fresh(path: Path) -> None:
    for suffix in ("", "-wal", "-shm"):
        p = Path(str(path) + suffix)
        if p.exists():
            p.unlink()


def make_base(path: Path) -> None:
    """同一检查点的主库状态：cues 表 + 12 条初始提示，已完全 checkpoint。"""
    fresh(path)
    conn = sqlite3.connect(path)
    conn.execute("PRAGMA page_size=4096")
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute(
        "CREATE TABLE cues("
        " id INTEGER PRIMARY KEY AUTOINCREMENT,"
        " cue_no TEXT UNIQUE NOT NULL,"
        " position TEXT NOT NULL,"
        " brightness INTEGER NOT NULL CHECK(brightness BETWEEN 0 AND 100))")
    conn.executemany(
        "INSERT INTO cues(cue_no, position, brightness) VALUES (?,?,?)",
        [(str(i), f"FOH-{1 + (i - 1) % 6}", 40) for i in range(1, 13)])
    conn.commit()
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    conn.close()


def run_txns(base: Path, work: Path, txns: list[list[tuple]]) -> bytes:
    """在主库副本上依次提交若干事务，返回（未 checkpoint 的）WAL 字节。"""
    fresh(work)
    shutil.copyfile(base, work)
    conn = sqlite3.connect(work)
    conn.execute("PRAGMA wal_autocheckpoint=0")  # 保留完整日志
    for txn in txns:
        for sql, params in txn:
            conn.execute(sql, params)
        conn.commit()
    data = Path(str(work) + "-wal").read_bytes()
    conn.close()
    fresh(work)
    return data


def normalize_round(wal: bytes, ckpt_seq: int, salt1: int, salt2: int) -> bytes:
    """把一份 WAL 改写到指定轮次（检查点序号 + 盐值）并重算两条校验链。

    模拟“同一轮日志”：两台机器从同一检查点各自记录，页内容相同的
    前缀帧在改写后逐字节一致。
    """
    buf = bytearray(wal)
    magic = struct.unpack(">I", buf[:4])[0]
    big = magic == 0x377F0683
    ps = struct.unpack(">I", buf[8:12])[0]
    struct.pack_into(">III", buf, 12, ckpt_seq, salt1, salt2)
    c1, c2 = _cksum(bytes(buf[:24]), 0, 0, big)
    struct.pack_into(">II", buf, 24, c1, c2)
    fs = FRAME_HEADER_SIZE + ps
    off, s1, s2 = WAL_HEADER_SIZE, c1, c2
    while off + fs <= len(buf):
        struct.pack_into(">II", buf, off + 8, salt1, salt2)
        s1, s2 = _cksum(bytes(buf[off:off + 8]), s1, s2, big)
        s1, s2 = _cksum(bytes(buf[off + 24:off + fs]), s1, s2, big)
        struct.pack_into(">II", buf, off + 16, s1, s2)
        off += fs
    return bytes(buf)


def shared_txns() -> list[list[tuple]]:
    """两台值班机一致执行的事务：T1 批量录 300 条提示，T2 局部调光。"""
    t1 = [("INSERT INTO cues(cue_no, position, brightness) VALUES (?,?,?)",
           (str(i), f"CH-{1 + i % 24}", 40)) for i in range(13, 313)]
    t2 = [("UPDATE cues SET brightness=65 WHERE id BETWEEN 5 AND 9", ()),
          ("INSERT INTO cues(cue_no, position, brightness) VALUES ('12.5','FOH-2',50)", ())]
    return [t1, t2]


def make_divergent() -> None:
    d = OUT / "divergent"
    d.mkdir(parents=True, exist_ok=True)
    base = d / "main.db"
    make_base(base)
    txns_a = shared_txns() + [
        [("UPDATE cues SET brightness=60 WHERE id>=13", ())],          # T3 分岔
        [("INSERT INTO cues VALUES(NULL,'900','FOH-1',80)", ())],      # T4
    ]
    txns_b = shared_txns() + [
        [("UPDATE cues SET brightness=75 WHERE id>=13", ())],          # T3 分岔
        [("INSERT INTO cues VALUES(NULL,'901','FOH-2',85)", ())],      # T4
    ]
    wal_a = run_txns(base, d / "_work_a.db", txns_a)
    wal_b = run_txns(base, d / "_work_b.db", txns_b)
    ra = parse_wal(wal_a, "WAL A")
    wal_b = normalize_round(wal_b, ra.header.ckpt_seq, ra.header.salt1, ra.header.salt2)
    (d / "wal_a.wal").write_bytes(wal_a)
    (d / "wal_b.wal").write_bytes(wal_b)

    rb = parse_wal(wal_b, "WAL B")
    assert ra.valid_frames == rb.valid_frames and ra.stop_reason == rb.stop_reason == "eof"
    diff = next(i for i, (x, y) in enumerate(zip(ra.frames, rb.frames), 1) if x.data != y.data)
    print(f"[divergent] 有效帧 A/B = {ra.valid_frames}/{rb.valid_frames}, "
          f"提交帧 A = {ra.commits}, 首个分歧帧 = {diff}")


def make_truncated() -> None:
    d = OUT / "truncated"
    d.mkdir(parents=True, exist_ok=True)
    base = d / "main.db"
    make_base(base)
    txns = shared_txns() + [
        [("UPDATE cues SET brightness=60 WHERE id>=13", ())],               # T3
        [("INSERT INTO cues VALUES(NULL,'FINAL','FOH-1',100)", ())],        # T4
    ]
    wal_full = run_txns(base, d / "_work.db", txns)
    rep = parse_wal(wal_full, "WAL A")
    fs = FRAME_HEADER_SIZE + rep.header.page_size
    second_commit = rep.commits[1]
    # 在 T3 中途下刀：保留到 second_commit+1 个完整帧，再留 137 字节残帧
    cut = WAL_HEADER_SIZE + (second_commit + 1) * fs + 137
    wal_trunc = wal_full[:cut]
    (d / "wal_a.wal").write_bytes(wal_full)
    (d / "wal_b.wal").write_bytes(wal_trunc)

    rb = parse_wal(wal_trunc, "WAL B")
    assert rb.stop_reason == "partial"
    print(f"[truncated] 有效帧 A/B = {rep.valid_frames}/{rb.valid_frames}, "
          f"提交帧 A = {rep.commits}, B 尾部不完整帧 = 第 {rb.stop_frame} 帧"
          f"（{rb.partial_tail} 字节）")


if __name__ == "__main__":
    make_divergent()
    make_truncated()
    print(f"样例已生成于 {OUT}")
