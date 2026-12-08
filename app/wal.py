"""SQLite WAL 双重核验与恢复核心逻辑。

流程：
1. 解析并校验两份 WAL 的日志头（魔数、版本、页大小、头校验和），不兼容即退回；
2. 逐帧（逐页）核验两条连续校验链（盐值 + 累计校验和），链断即停；
3. 比对两条链的共同前缀，只回放到两边一致的最后一个提交帧；
4. 没有共同提交帧时交付主库原状态；
5. 产出可独立打开的 SQLite 单文件（journal_mode=DELETE），并做 integrity_check。
"""
from __future__ import annotations

import shutil
import sqlite3
import struct
from dataclasses import dataclass, field
from pathlib import Path

WAL_MAGIC_LE = 0x377F0682  # 校验和按小端字节序计算
WAL_MAGIC_BE = 0x377F0683  # 校验和按大端字节序计算
WAL_VERSION = 3007000
WAL_HEADER_SIZE = 32
FRAME_HEADER_SIZE = 24
MIN_PAGE_SIZE = 512
MAX_PAGE_SIZE = 4096  # 页大小限 4 KiB

STOP_TEXT = {
    "eof": "完整结束",
    "partial": "尾部有不完整帧",
    "checksum": "校验和不匹配",
    "salt": "帧盐值与日志头不符",
}


class WalError(Exception):
    """日志头不兼容或输入无效，触发退回。"""


def _cksum(data: bytes, s1: int, s2: int, big: bool) -> tuple[int, int]:
    """SQLite WAL 累计校验和（每 8 字节两个 32 位字）。"""
    fmt = ">II" if big else "<II"
    for off in range(0, len(data), 8):
        x0, x1 = struct.unpack_from(fmt, data, off)
        s1 = (s1 + x0 + s2) & 0xFFFFFFFF
        s2 = (s2 + x1 + s1) & 0xFFFFFFFF
    return s1, s2


@dataclass
class WalHeader:
    magic: int
    big_endian: bool
    version: int
    page_size: int
    ckpt_seq: int
    salt1: int
    salt2: int
    cks: tuple[int, int]


@dataclass
class Frame:
    index: int        # 1 起始的帧号
    pgno: int
    commit_size: int  # 非 0 即提交帧，值为提交后数据库页数
    data: bytes


@dataclass
class WalReport:
    name: str
    header: WalHeader
    frames_total: int = 0          # 文件内完整帧数
    partial_tail: int = 0          # 尾部不完整帧的字节数
    frames: list[Frame] = field(default_factory=list)  # 通过核验的有效帧
    stop_reason: str = "eof"       # eof | partial | checksum | salt
    stop_frame: int | None = None  # 链中断处帧号（1 起始）

    @property
    def valid_frames(self) -> int:
        return len(self.frames)

    @property
    def commits(self) -> list[int]:
        return [f.index for f in self.frames if f.commit_size]


def _check_page_size(page_size: int, who: str) -> None:
    if page_size < MIN_PAGE_SIZE or page_size > MAX_PAGE_SIZE or (page_size & (page_size - 1)):
        raise WalError(f"{who} 页大小 {page_size} 字节无效或超过 4 KiB 限制")


def parse_header(buf: bytes, name: str) -> WalHeader:
    if len(buf) < WAL_HEADER_SIZE:
        raise WalError(f"{name} 不足 32 字节，没有可核验的日志头")
    magic, version, page_size, ckpt_seq, salt1, salt2, c1, c2 = struct.unpack(
        ">8I", buf[:WAL_HEADER_SIZE]
    )
    if magic == WAL_MAGIC_LE:
        big = False
    elif magic == WAL_MAGIC_BE:
        big = True
    else:
        raise WalError(f"{name} 魔数 0x{magic:08X} 不是 SQLite WAL 日志")
    if version != WAL_VERSION:
        raise WalError(f"{name} 日志格式版本 {version} 不受支持（要求 3007000）")
    _check_page_size(page_size, name)
    cc1, cc2 = _cksum(buf[:24], 0, 0, big)
    if (cc1, cc2) != (c1, c2):
        raise WalError(f"{name} 日志头校验和不匹配，头部已损坏")
    return WalHeader(magic, big, version, page_size, ckpt_seq, salt1, salt2, (c1, c2))


def parse_wal(buf: bytes, name: str) -> WalReport:
    """解析一份 WAL，逐帧核验盐值与累计校验和，返回有效帧前缀。"""
    hdr = parse_header(buf, name)  # 头部不兼容直接抛 WalError -> 退回
    rep = WalReport(name=name, header=hdr)
    fs = FRAME_HEADER_SIZE + hdr.page_size
    body = len(buf) - WAL_HEADER_SIZE
    rep.frames_total = body // fs
    rep.partial_tail = body % fs
    s1, s2 = hdr.cks
    off = WAL_HEADER_SIZE
    for i in range(1, rep.frames_total + 1):
        fh = buf[off:off + FRAME_HEADER_SIZE]
        pgno, ntrunc, fs1, fs2, c1, c2 = struct.unpack(">6I", fh)
        data = buf[off + FRAME_HEADER_SIZE:off + fs]
        if (fs1, fs2) != (hdr.salt1, hdr.salt2):
            rep.stop_reason, rep.stop_frame = "salt", i
            break
        s1, s2 = _cksum(fh[:8], s1, s2, hdr.big_endian)
        s1, s2 = _cksum(data, s1, s2, hdr.big_endian)
        if (s1, s2) != (c1, c2):
            rep.stop_reason, rep.stop_frame = "checksum", i
            break
        rep.frames.append(Frame(i, pgno, ntrunc, data))
        off += fs
    else:
        if rep.partial_tail:
            rep.stop_reason, rep.stop_frame = "partial", rep.frames_total + 1
    return rep


def read_db_page_size(buf: bytes) -> int:
    if len(buf) < 100 or buf[:16] != b"SQLite format 3\x00":
        raise WalError("主库不是有效的 SQLite 数据库文件")
    ps = struct.unpack(">H", buf[16:18])[0]
    ps = 65536 if ps == 1 else ps
    _check_page_size(ps, "主库")
    return ps


def wal_report_dict(rep: WalReport) -> dict:
    h = rep.header
    return {
        "name": rep.name,
        "endian": "大端" if h.big_endian else "小端",
        "page_size": h.page_size,
        "ckpt_seq": h.ckpt_seq,
        "salt1": f"{h.salt1:08X}",
        "salt2": f"{h.salt2:08X}",
        "frames_total": rep.frames_total,
        "partial_tail": rep.partial_tail,
        "valid_frames": rep.valid_frames,
        "commits": rep.commits,
        "stop_reason": STOP_TEXT[rep.stop_reason],
        "stop_frame": rep.stop_frame,
    }


# ---- 提示预览 ----------------------------------------------------------

_CUE_COLS = {"cue", "cue_no", "cue_number", "cues", "q", "提示号"}
_POS_COLS = {"position", "pos", "fixture", "channel", "light", "unit", "灯位"}
_BRI_COLS = {"brightness", "intensity", "level", "dimmer", "亮度"}


def _quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def build_preview(conn: sqlite3.Connection, limit: int = 50) -> dict | None:
    """找一张含 提示号/灯位/亮度 的表做预览；找不到则预览第一张用户表。"""
    tables = [r[0] for r in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table' "
        "AND name NOT LIKE 'sqlite_%' ORDER BY name")]
    if not tables:
        return None
    chosen: tuple[str, list[str]] | None = None
    for t in tables:
        cols = [r[1] for r in conn.execute(f"PRAGMA table_info({_quote_ident(t)})")]
        low = {c.lower(): c for c in cols}
        cue = next((low[c] for c in _CUE_COLS if c in low), None)
        pos = next((low[c] for c in _POS_COLS if c in low), None)
        bri = next((low[c] for c in _BRI_COLS if c in low), None)
        if cue and pos and bri:
            chosen = (t, [cue, pos, bri])
            break
    if chosen is None:
        t = tables[0]
        cols = [r[1] for r in conn.execute(f"PRAGMA table_info({_quote_ident(t)})")]
        chosen = (t, cols[:3])
    t, cols = chosen
    total = conn.execute(f"SELECT COUNT(*) FROM {_quote_ident(t)}").fetchone()[0]
    sel = ", ".join(_quote_ident(c) for c in cols)
    rows = conn.execute(f"SELECT {sel} FROM {_quote_ident(t)} LIMIT ?", (limit,)).fetchall()
    return {"table": t, "columns": cols,
            "rows": [["" if v is None else v for v in row] for row in rows],
            "total": total, "limit": limit}


# ---- 恢复主流程 --------------------------------------------------------

def recover(main_path: str | Path, wal_a_path: str | Path,
            wal_b_path: str | Path, out_path: str | Path) -> dict:
    """双 WAL 核验恢复。返回可 JSON 序列化的结果字典。"""
    res: dict = {
        "status": "rejected",          # recovered | no_common_commit | rejected
        "messages": [],
        "wals": [],
        "common_prefix": 0,
        "recovered_commit_frame": None,
        "divergence_frame": None,
        "first_issue": None,
        "replayed_frames": 0,
        "db_pages": None,
        "integrity": None,
        "preview": None,
        "download": False,
    }
    main_path, out_path = Path(main_path), Path(out_path)

    try:
        db_ps = read_db_page_size(main_path.read_bytes())
    except WalError as e:
        res["messages"].append(f"主库检查未通过：{e}。已退回，未做任何改动。")
        return res

    try:
        reps = [parse_wal(Path(p).read_bytes(), name)
                for p, name in ((wal_a_path, "WAL A"), (wal_b_path, "WAL B"))]
    except WalError as e:
        res["messages"].append(f"日志头不兼容，已退回：{e}")
        return res
    res["wals"] = [wal_report_dict(r) for r in reps]

    # 两份日志头 + 主库之间的兼容性比对（同一检查点、同一轮）
    ha, hb = reps[0].header, reps[1].header
    problems = []
    if ha.page_size != db_ps:
        problems.append(f"WAL A 页大小 {ha.page_size} 与主库 {db_ps} 不一致")
    if hb.page_size != db_ps:
        problems.append(f"WAL B 页大小 {hb.page_size} 与主库 {db_ps} 不一致")
    if ha.magic != hb.magic:
        problems.append("两份日志魔数（校验和字节序）不一致")
    if ha.ckpt_seq != hb.ckpt_seq:
        problems.append(f"检查点序号不一致（{ha.ckpt_seq} / {hb.ckpt_seq}），不是同一轮")
    if (ha.salt1, ha.salt2) != (hb.salt1, hb.salt2):
        problems.append("盐值不一致，两份日志不是同一轮")
    if problems:
        res["messages"].append("日志头不兼容，已退回：" + "；".join(problems))
        return res

    fa, fb = reps[0].frames, reps[1].frames

    # 两条连续校验链的共同前缀（逐帧字节级比对）
    k = 0
    for x, y in zip(fa, fb):
        if x.pgno == y.pgno and x.commit_size == y.commit_size and x.data == y.data:
            k += 1
        else:
            break
    res["common_prefix"] = k
    if k < min(len(fa), len(fb)):
        res["divergence_frame"] = k + 1

    # 共同前缀内最后一个两边一致的提交点
    commits = [f.index for f in fa[:k] if f.commit_size]
    last_commit = commits[-1] if commits else None

    shutil.copyfile(main_path, out_path)  # 原件不动，在副本上回放
    if last_commit is not None:
        res["status"] = "recovered"
        res["recovered_commit_frame"] = last_commit
        res["replayed_frames"] = last_commit
        ps = ha.page_size
        with open(out_path, "r+b") as fh:
            for f in fa[:last_commit]:
                fh.seek((f.pgno - 1) * ps)
                fh.write(f.data)
            fh.truncate(fa[last_commit - 1].commit_size * ps)
        res["messages"].append(
            f"两条校验链共同前缀 {k} 帧，已回放到两边一致的最后提交点：第 {last_commit} 帧。")
    else:
        res["status"] = "no_common_commit"
        res["messages"].append("两份日志没有共同的提交帧，按主库原状态交付。")

    # 首个缺帧 / 坏帧 / 分歧位置
    issues: list[tuple[int, str]] = []
    if res["divergence_frame"]:
        issues.append((res["divergence_frame"], "两份日志内容分歧"))
    for rep in reps:
        if rep.stop_reason == "checksum":
            issues.append((rep.stop_frame, f"{rep.name} 校验和不匹配（坏帧）"))
        elif rep.stop_reason == "salt":
            issues.append((rep.stop_frame, f"{rep.name} 帧盐值与日志头不符"))
        elif rep.stop_reason == "partial":
            issues.append((rep.stop_frame,
                           f"{rep.name} 帧不完整（文件尾部截断，余 {rep.partial_tail} 字节）"))
    if res["divergence_frame"] is None and len(fa) != len(fb):
        shorter = reps[0] if len(fa) < len(fb) else reps[1]
        if shorter.stop_reason == "eof":
            issues.append((shorter.valid_frames + 1,
                           f"{shorter.name} 缺帧（比对端多出 {abs(len(fa) - len(fb))} 帧）"))
    if issues:
        issues.sort(key=lambda t: t[0])
        res["first_issue"] = {"frame": issues[0][0], "detail": issues[0][1]}
        for fr, txt in issues:
            res["messages"].append(f"第 {fr} 帧：{txt}。")
    else:
        res["messages"].append("两份日志完全一致，未发现缺帧、坏帧或分歧。")

    _finalize(out_path, res)
    res["download"] = True
    return res


def _finalize(out_path: Path, res: dict) -> None:
    """把产物转成可独立打开的单文件并做完整性检查与预览。"""
    conn = sqlite3.connect(out_path)
    try:
        mode = conn.execute("PRAGMA journal_mode=DELETE").fetchone()[0]
        res["messages"].append(f"已转换为独立单文件（journal_mode={mode}）。")
        rows = conn.execute("PRAGMA integrity_check").fetchall()
        res["integrity"] = "ok" if [r[0] for r in rows] == ["ok"] else \
            "; ".join(r[0] for r in rows[:5])
        res["db_pages"] = conn.execute("PRAGMA page_count").fetchone()[0]
        res["preview"] = build_preview(conn)
    except sqlite3.DatabaseError as e:
        res["integrity"] = f"检查失败：{e}"
        res["messages"].append(f"警告：产物打开自检时出错：{e}")
    finally:
        conn.close()
