# 灯光提示 WAL 恢复台

剧场切换备用灯光台前，用两台值班机各自留存的 WAL 日志找回灯光提示。
上传**同一检查点**的 SQLite 主库备份与**同一轮**的两份 WAL，系统逐页核验
两条连续校验链，只回放到**两边一致的最后一个提交点**，产出可独立打开的
SQLite 单文件。

## 规则

- 页大小限 4 KiB（主库与 WAL 必须一致，且 ≤ 4096）。
- 日志头不兼容（魔数 / 版本 / 头校验和 / 页大小 / 检查点序号 / 盐值不符）直接退回，不做任何恢复。
- 逐帧核验盐值与累计校验和，链在首个坏帧处终止；只取两条链的共同前缀。
- 共同前缀内没有提交帧 → 交付主库原状态。
- 页面显示恢复到的提交帧号，以及首个缺帧 / 坏帧 / 分歧的位置。
- 上传的原件只读留存（`data/jobs/<id>/`），恢复在副本上进行。
- 结果页预览提示号、灯位、亮度；下载文件已转为 `journal_mode=DELETE` 的独立单文件。

## 启动（Docker Compose）

```bash
docker compose up --build
# 打开 http://localhost:8000
```

本地开发（Python 3.11+）：

```bash
pip install -r requirements.txt
cd app && uvicorn main:app --reload
```

## 样例

```bash
python3 samples/make_samples.py
```

生成两组样例（各含 `main.db`、`wal_a.wal`、`wal_b.wal`）：

| 目录 | 场景 | 预期结果 |
| --- | --- | --- |
| `samples/out/divergent/` | 事务中途分岔：T3 多页批量调光在两机间产生不同页内容 | 回放到 T2 的提交帧，报告 T3 中的首个分歧帧 |
| `samples/out/truncated/` | 单边截断：B 机 WAL 在 T3 中途被截断（尾部半个帧） | 回放到 T2 的提交帧，报告 B 的首个不完整帧 / 缺帧 |

用 curl 试跑：

```bash
curl -F main_db=@samples/out/divergent/main.db \
     -F wal_a=@samples/out/divergent/wal_a.wal \
     -F wal_b=@samples/out/divergent/wal_b.wal \
     http://localhost:8000/recover
```

## 接口

- `GET /` 上传页
- `POST /recover` 表单字段 `main_db`、`wal_a`、`wal_b`，返回结果页
- `GET /download/{job}` 下载恢复产物（退回的任务无产物，返回 404）
- `GET /healthz` 健康检查

## 已知边界

- 只认 WAL 头里的检查点序号 + 盐值判断“同一轮”；主库文件本身不含可比对
  的轮次信息，页大小一致是唯一能与主库核对的项。
- 空 WAL（不足 32 字节）视为没有可核验的日志头，按不兼容退回。
- 上传原件与恢复产物保留在 `data/jobs/` 下，需自行定期清理。
- 大端主机生成的 WAL（魔数 `0x377F0683`）支持解析，但样例未覆盖。
