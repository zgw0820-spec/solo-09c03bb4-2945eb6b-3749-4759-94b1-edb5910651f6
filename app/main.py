"""灯光提示 WAL 恢复台 —— FastAPI 网页入口。

上传同一检查点的主库备份与两份同轮 WAL，逐页核验两条校验链，
只回放到两边一致的最后一个提交点，产出可独立打开的 SQLite 单文件。
上传的原件只读留存，绝不被修改。
"""
from __future__ import annotations

import json
import os
import uuid
from pathlib import Path

from fastapi import FastAPI, File, HTTPException, Request, UploadFile
from fastapi.responses import FileResponse
from fastapi.templating import Jinja2Templates

from wal import recover

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = Path(os.environ.get("DATA_DIR", BASE_DIR.parent / "data"))
MAX_UPLOAD = 512 * 1024 * 1024  # 单个上传文件上限 512 MiB

app = FastAPI(title="灯光提示 WAL 恢复台")
templates = Jinja2Templates(directory=str(BASE_DIR / "templates"))


@app.get("/")
def index(request: Request):
    return templates.TemplateResponse(request, "index.html")


@app.get("/healthz")
def healthz():
    return {"ok": True}


async def _save_original(uf: UploadFile, dest: Path) -> None:
    """原件落盘并置为只读，恢复过程只读它、不写它。"""
    data = await uf.read()
    if len(data) > MAX_UPLOAD:
        raise HTTPException(413, f"{uf.filename or dest.name} 超过 {MAX_UPLOAD // 2**20} MiB 上限")
    dest.write_bytes(data)
    os.chmod(dest, 0o444)


@app.post("/recover")
async def recover_view(
    request: Request,
    main_db: UploadFile = File(..., description="同一检查点的主库备份"),
    wal_a: UploadFile = File(..., description="值班机 A 的 WAL"),
    wal_b: UploadFile = File(..., description="值班机 B 的 WAL"),
):
    job = uuid.uuid4().hex[:12]
    job_dir = DATA_DIR / "jobs" / job
    job_dir.mkdir(parents=True)
    await _save_original(main_db, job_dir / "main.db")
    await _save_original(wal_a, job_dir / "wal_a.wal")
    await _save_original(wal_b, job_dir / "wal_b.wal")

    result = recover(
        job_dir / "main.db",
        job_dir / "wal_a.wal",
        job_dir / "wal_b.wal",
        job_dir / "recovered.sqlite",
    )
    result["job"] = job
    result["originals"] = {
        "main_db": main_db.filename, "wal_a": wal_a.filename, "wal_b": wal_b.filename,
    }
    (job_dir / "result.json").write_text(
        json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    return templates.TemplateResponse(request, "result.html", {"r": result, "job": job})


@app.get("/download/{job}")
def download(job: str):
    if not job.isalnum():
        raise HTTPException(404, "任务不存在")
    path = DATA_DIR / "jobs" / job / "recovered.sqlite"
    if not path.is_file():
        raise HTTPException(404, "该任务没有可下载的恢复产物（可能已被退回）")
    return FileResponse(path, filename="recovered-cues.sqlite",
                        media_type="application/vnd.sqlite3")
