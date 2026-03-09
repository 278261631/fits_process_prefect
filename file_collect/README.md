# file_collect 控制台采集程序

该程序用于实时收集指定目录中的“配置文件”，并按规则校验。  
每条处理都会记录到按天分割的日志文件中，日志包含：

- 文件完整路径
- 状态（校验通过/失败、移交成功/失败等）
- 结果（是否符合要求、是否移交到后续流程）

程序默认会尝试接入 Prefect（用于动态展示），但 Prefect 异常不会影响采集主流程。

## 1. 准备目录

默认配置基于 `file_collect` 目录：

- `watch/`：监听目录
- `logs/`：按天日志目录
- `handoff/`：移交目录（copy/move 模式）

## 2. 运行

在 `file_collect` 目录下执行：

```bash
python collector.py --config ./config.json
```

## 3. 配置说明（config.json）

- `watch_dir`: 监听目录
- `scan_interval_seconds`: 轮询间隔（秒）
- `log_dir`: 日志目录（按 `YYYY-MM-DD.log` 分文件）
- `rules.include_globs`: 文件匹配模式
- `rules.filename_regex`: 文件名正则
- `rules.min_size_bytes` / `max_size_bytes`: 文件大小限制
- `rules.stable_seconds`: 文件稳定时间（避免写入中被处理）
- `handoff.enabled`: 是否移交
- `handoff.mode`: `none | copy | move`
- `handoff.target_dir`: 移交目标目录
- `prefect.mode`: `local | server | cloud`
- `prefect.api_url`: Prefect API 地址（默认本机）
- `prefect.api_key`: Prefect Cloud/Server Token（本机可留空）
- `prefect.profile`: Prefect Profile 名称
- `prefect.flow_name`: Prefect Flow 名称
- `prefect.flow_run_name_prefix`: Prefect Run 名称前缀（可用中文，实际名称会拼接时间戳）

程序会默认始终尝试使用 Prefect；如果 Prefect 不可用或运行异常，会自动降级为本地模式继续运行。

## 4. 日志示例（JSON Lines）

```json
{"timestamp":"2026-03-09T13:00:00","file_path":"D:\\...\\watch\\app.yaml","status":"handoff_success","is_qualified":true,"is_handed_off":true,"result":"符合规则; 已复制到: D:\\...\\handoff\\app.yaml"}
```
