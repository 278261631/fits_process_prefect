from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import re
import shutil
import sys
import time
import traceback
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict

try:
    from prefect import flow, get_run_logger, task

    PREFECT_AVAILABLE = True
except Exception:
    PREFECT_AVAILABLE = False
    flow = None
    task = None


DEFAULT_PATTERNS = ["*.json", "*.yaml", "*.yml", "*.ini", "*.cfg", "*.conf"]


@dataclass
class RuleConfig:
    include_globs: list[str] = field(default_factory=lambda: DEFAULT_PATTERNS.copy())
    filename_regex: str = ".*"
    min_size_bytes: int = 1
    max_size_bytes: int = 10 * 1024 * 1024
    stable_seconds: int = 2


@dataclass
class HandoffConfig:
    enabled: bool = False
    mode: str = "none"  # none | copy | move
    target_dir: str = ""


@dataclass
class PrefectConfig:
    mode: str = "local"  # local | server | cloud
    api_url: str = "http://127.0.0.1:4200/api"
    api_key: str = ""
    profile: str = "local"
    flow_name: str = "file-collect-daemon"


@dataclass
class AppConfig:
    watch_dir: str = "."
    scan_interval_seconds: int = 2
    log_dir: str = "./logs"
    rules: RuleConfig = field(default_factory=RuleConfig)
    handoff: HandoffConfig = field(default_factory=HandoffConfig)
    prefect: PrefectConfig = field(default_factory=PrefectConfig)


@dataclass
class FileState:
    size: int
    mtime: float
    first_seen_at: float
    last_seen_at: float
    processed: bool = False


def ensure_dir(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True)


def load_config(config_path: Path) -> AppConfig:
    with config_path.open("r", encoding="utf-8") as f:
        raw = json.load(f)

    rules_raw = raw.get("rules", {})
    handoff_raw = raw.get("handoff", {})
    prefect_raw = raw.get("prefect", {})

    rules = RuleConfig(
        include_globs=rules_raw.get("include_globs", DEFAULT_PATTERNS.copy()),
        filename_regex=rules_raw.get("filename_regex", ".*"),
        min_size_bytes=int(rules_raw.get("min_size_bytes", 1)),
        max_size_bytes=int(rules_raw.get("max_size_bytes", 10 * 1024 * 1024)),
        stable_seconds=int(rules_raw.get("stable_seconds", 2)),
    )
    handoff = HandoffConfig(
        enabled=bool(handoff_raw.get("enabled", False)),
        mode=handoff_raw.get("mode", "none"),
        target_dir=handoff_raw.get("target_dir", ""),
    )
    prefect = PrefectConfig(
        mode=prefect_raw.get("mode", "local"),
        api_url=prefect_raw.get("api_url", "http://127.0.0.1:4200/api"),
        api_key=prefect_raw.get("api_key", ""),
        profile=prefect_raw.get("profile", "local"),
        flow_name=prefect_raw.get("flow_name", "file-collect-daemon"),
    )
    return AppConfig(
        watch_dir=raw.get("watch_dir", "."),
        scan_interval_seconds=int(raw.get("scan_interval_seconds", 2)),
        log_dir=raw.get("log_dir", "./logs"),
        rules=rules,
        handoff=handoff,
        prefect=prefect,
    )


def is_file_stable(state: FileState, now_ts: float, stable_seconds: int) -> bool:
    return (now_ts - state.first_seen_at) >= stable_seconds


def validate_file(path: Path, rule: RuleConfig) -> tuple[bool, str]:
    name = path.name
    if not re.match(rule.filename_regex, name):
        return False, f"filename_regex 不匹配: {rule.filename_regex}"

    try:
        size = path.stat().st_size
    except FileNotFoundError:
        return False, "文件在校验时不存在"

    if size < rule.min_size_bytes:
        return False, f"文件过小: {size} < {rule.min_size_bytes}"
    if size > rule.max_size_bytes:
        return False, f"文件过大: {size} > {rule.max_size_bytes}"
    return True, "符合规则"


def log_event(log_dir: Path, event: dict) -> None:
    ensure_dir(log_dir)
    day_file = log_dir / f"{dt.date.today().isoformat()}.log"
    with day_file.open("a", encoding="utf-8") as f:
        f.write(json.dumps(event, ensure_ascii=False) + "\n")


def handoff_file(path: Path, handoff: HandoffConfig) -> tuple[bool, str]:
    if not handoff.enabled or handoff.mode == "none":
        return False, "未启用移交"

    target_dir = Path(handoff.target_dir)
    ensure_dir(target_dir)
    target_file = target_dir / path.name

    if handoff.mode == "copy":
        shutil.copy2(path, target_file)
        return True, f"已复制到: {target_file}"
    if handoff.mode == "move":
        shutil.move(str(path), str(target_file))
        return True, f"已移动到: {target_file}"
    return False, f"未知 handoff.mode: {handoff.mode}"


def _emit_console(event: dict) -> None:
    print(
        f"[{event['timestamp']}] {event['status']} | "
        f"qualified={event['is_qualified']} handed_off={event['is_handed_off']} | "
        f"{event['file_path']} | {event['result']}",
        flush=True,
    )


def _build_event(file_path: Path, status: str, is_qualified: bool, is_handed_off: bool, result: str) -> dict:
    return {
        "timestamp": dt.datetime.now().isoformat(timespec="seconds"),
        "file_path": str(file_path.resolve()),
        "status": status,
        "is_qualified": is_qualified,
        "is_handed_off": is_handed_off,
        "result": result,
    }


def _log_runtime_error(cfg: AppConfig, file_path: Path, stage: str, exc: Exception, prefect_logger=None) -> None:
    trace = traceback.format_exc()
    error_event = {
        "timestamp": dt.datetime.now().isoformat(timespec="seconds"),
        "file_path": str(file_path),
        "status": "runtime_error",
        "is_qualified": "-",
        "is_handed_off": "-",
        "result": f"stage={stage}; error={type(exc).__name__}: {exc}; traceback={trace}",
    }
    log_event(Path(cfg.log_dir), error_event)
    _emit_console(error_event)

    if prefect_logger:
        try:
            prefect_logger.error(
                "runtime_error stage=%s file=%s error=%s traceback=%s",
                stage,
                error_event["file_path"],
                f"{type(exc).__name__}: {exc}",
                trace,
            )
        except Exception:
            pass


def process_file(path: Path, cfg: AppConfig, prefect_logger=None) -> None:
    qualified, validation_msg = validate_file(path, cfg.rules)

    handed_off = False
    result_msg = validation_msg
    status = "validated_failed"

    if qualified:
        status = "validated_passed"
        handed_off, handoff_msg = handoff_file(path, cfg.handoff)
        result_msg = f"{validation_msg}; {handoff_msg}"
        if handed_off:
            status = "handoff_success"
        elif cfg.handoff.enabled:
            status = "handoff_skipped_or_failed"

    event = _build_event(
        file_path=path,
        status=status,
        is_qualified=qualified,
        is_handed_off=handed_off,
        result=result_msg,
    )

    log_event(Path(cfg.log_dir), event)
    _emit_console(event)

    if prefect_logger:
        try:
            prefect_logger.info(
                "file=%s status=%s qualified=%s handed_off=%s result=%s",
                event["file_path"],
                event["status"],
                event["is_qualified"],
                event["is_handed_off"],
                event["result"],
            )
        except Exception as exc:
            # Prefect 仅作为展示层，异常不能影响主采集流程
            fallback_event = {
                "timestamp": dt.datetime.now().isoformat(timespec="seconds"),
                "status": "prefect_log_failed",
                "file_path": event["file_path"],
                "result": f"Prefect 上报失败，已忽略: {exc}",
            }
            log_event(Path(cfg.log_dir), fallback_event)


def run_collector(cfg: AppConfig, prefect_logger=None) -> None:
    watch_dir = Path(cfg.watch_dir)
    ensure_dir(watch_dir)
    ensure_dir(Path(cfg.log_dir))
    if cfg.handoff.target_dir:
        ensure_dir(Path(cfg.handoff.target_dir))

    states: Dict[str, FileState] = {}
    include_globs = cfg.rules.include_globs or DEFAULT_PATTERNS.copy()

    startup_event = {
        "timestamp": dt.datetime.now().isoformat(timespec="seconds"),
        "status": "collector_started",
        "watch_dir": str(watch_dir.resolve()),
        "scan_interval_seconds": cfg.scan_interval_seconds,
        "patterns": include_globs,
    }
    log_event(Path(cfg.log_dir), startup_event)
    _emit_console(
        {
            "timestamp": startup_event["timestamp"],
            "status": startup_event["status"],
            "is_qualified": "-",
            "is_handed_off": "-",
            "file_path": startup_event["watch_dir"],
            "result": f"patterns={include_globs}",
        }
    )

    while True:
        now_ts = time.time()
        for pattern in include_globs:
            for file_path in watch_dir.rglob(pattern):
                if not file_path.is_file():
                    continue

                key = str(file_path.resolve())
                existing = states.get(key)
                try:
                    stat = file_path.stat()
                    if existing is None:
                        states[key] = FileState(
                            size=stat.st_size,
                            mtime=stat.st_mtime,
                            first_seen_at=now_ts,
                            last_seen_at=now_ts,
                        )
                        continue

                    if existing.processed:
                        continue

                    if stat.st_size != existing.size or stat.st_mtime != existing.mtime:
                        existing.size = stat.st_size
                        existing.mtime = stat.st_mtime
                        existing.first_seen_at = now_ts
                        existing.last_seen_at = now_ts
                        continue

                    existing.last_seen_at = now_ts
                    if is_file_stable(existing, now_ts, cfg.rules.stable_seconds):
                        process_file(file_path, cfg, prefect_logger=prefect_logger)
                        existing.processed = True
                except Exception as exc:
                    _log_runtime_error(cfg, file_path, "scan_or_process", exc, prefect_logger=prefect_logger)
                    if existing is not None:
                        existing.processed = True

        time.sleep(max(1, cfg.scan_interval_seconds))


def apply_prefect_runtime_config(prefect_cfg: PrefectConfig) -> None:
    if prefect_cfg.profile:
        os.environ["PREFECT_PROFILE"] = prefect_cfg.profile
    if prefect_cfg.api_url:
        os.environ["PREFECT_API_URL"] = prefect_cfg.api_url
    if prefect_cfg.api_key:
        os.environ["PREFECT_API_KEY"] = prefect_cfg.api_key


if PREFECT_AVAILABLE:

    @task(name="run-local-collector-task", log_prints=True)
    def run_local_collector_task(cfg: AppConfig) -> None:
        logger = get_run_logger()
        run_collector(cfg, prefect_logger=logger)

    def run_prefect_flow(cfg: AppConfig) -> None:
        @flow(name=cfg.prefect.flow_name, log_prints=True)
        def dynamic_prefect_flow() -> None:
            run_local_collector_task(cfg)

        dynamic_prefect_flow()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="实时收集并校验配置文件，支持按天日志与可选 Prefect 动态展示")
    parser.add_argument(
        "--config",
        default="./config.json",
        help="配置文件路径（JSON）",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    config_path = Path(args.config)
    if not config_path.exists():
        print(f"配置文件不存在: {config_path}", file=sys.stderr)
        return 1

    cfg = load_config(config_path)

    apply_prefect_runtime_config(cfg.prefect)

    use_prefect = PREFECT_AVAILABLE
    if use_prefect:
        try:
            run_prefect_flow(cfg)
            return 0
        except Exception as exc:
            # Prefect 无法使用时，自动降级到本地模式，保障采集不断
            degrade_event = {
                "timestamp": dt.datetime.now().isoformat(timespec="seconds"),
                "status": "prefect_degraded_to_local",
                "file_path": str(Path(cfg.watch_dir).resolve()),
                "result": f"Prefect 启动/运行异常，切换本地模式: {exc}",
            }
            log_event(Path(cfg.log_dir), degrade_event)
            _emit_console(
                {
                    "timestamp": degrade_event["timestamp"],
                    "status": degrade_event["status"],
                    "is_qualified": "-",
                    "is_handed_off": "-",
                    "file_path": degrade_event["file_path"],
                    "result": degrade_event["result"],
                }
            )

    run_collector(cfg)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
