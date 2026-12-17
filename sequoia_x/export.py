"""Aggregate Sequoia strategy results and write the source-side JSON spool."""

from __future__ import annotations

import json
import math
import os
import re
import sqlite3
import tempfile
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
from time import monotonic

from sequoia_x.core.logger import get_logger
from sequoia_x.data.engine import DataEngine, shanghai_today
from sequoia_x.data.providers.base import BarRequest, provider_deadline
from sequoia_x.notify.feishu import FeishuNotifier
from sequoia_x.strategy.base import BaseStrategy

logger = get_logger(__name__)

__all__ = [
    "EXPECTED_STRATEGIES",
    "SOURCE_SCHEMA_VERSION",
    "StockMetadata",
    "StrategyResultsContractError",
    "collect_strategy_results",
    "read_strategy_results_spool",
    "send_raw_strategy_notifications",
    "write_strategy_results_spool",
]

EXPECTED_STRATEGIES = (
    "MaVolumeStrategy",
    "TurtleTradeStrategy",
    "HighTightFlagStrategy",
    "LimitUpShakeoutStrategy",
    "UptrendLimitDownStrategy",
    "RpsBreakoutStrategy",
    "PrivatePlacementStrategy",
)
SOURCE_SCHEMA_VERSION = "1.0"
_SOURCE_CODE_PATTERN = re.compile(r"^[0-9]{6}$")


class StrategyResultsContractError(ValueError):
    """Raised when a source strategy result cannot cross the spool boundary."""


@dataclass(frozen=True, slots=True)
class StockMetadata:
    """Name and latest close required to enrich a selected source code."""

    name: str
    close: float


def _safe_error_message(exc: Exception) -> str:
    message = re.sub(r"https?://\S+", "<redacted-url>", str(exc).strip())
    message = re.sub(
        r"(?i)\b(?:token|secret|password|webhook|api[_-]?key)\s*[=:]\s*\S+",
        "<redacted-secret>",
        message,
    )
    return message[:500] or "strategy execution failed"


def _validate_source_code(code: object, context: str) -> str:
    if not isinstance(code, str) or _SOURCE_CODE_PATTERN.fullmatch(code) is None:
        raise StrategyResultsContractError(f"{context} must be exactly six digits")
    return code


def _validate_selected_codes(value: object, strategy_name: str) -> list[str]:
    if not isinstance(value, list):
        raise StrategyResultsContractError(f"{strategy_name}.run() must return list[str]")
    return [
        _validate_source_code(code, f"{strategy_name}.run()[{index}]")
        for index, code in enumerate(value)
    ]


def _validate_stock_metadata(value: object, code: str) -> StockMetadata:
    if not isinstance(value, StockMetadata):
        raise StrategyResultsContractError(
            f"metadata resolver did not return StockMetadata for {code}"
        )
    if not isinstance(value.name, str) or not value.name.strip():
        raise StrategyResultsContractError(f"metadata name is missing for {code}")
    if isinstance(value.close, bool) or not isinstance(value.close, (int, float)):
        raise StrategyResultsContractError(f"metadata close is invalid for {code}")
    close = float(value.close)
    if not math.isfinite(close) or close < 0:
        raise StrategyResultsContractError(f"metadata close is invalid for {code}")
    return StockMetadata(name=value.name.strip(), close=close)


def _latest_local_close(engine: object, code: str) -> float | None:
    get_ohlcv = getattr(engine, "get_ohlcv", None)
    if not callable(get_ohlcv):
        return None
    try:
        frame = get_ohlcv(code)
    except (OSError, sqlite3.Error, KeyError, ValueError):
        return None
    if frame is None or getattr(frame, "empty", True) or "close" not in frame:
        return None

    for value in reversed(frame["close"].tolist()):
        try:
            close = float(value)
        except (TypeError, ValueError):
            continue
        if math.isfinite(close) and close >= 0:
            return close
    return None


def _fetch_latest_closes(
    engine: DataEngine, codes: Sequence[str], end_date: date
) -> dict[str, float]:
    """Resolve missing closes from the active data source through the selected trading day."""
    start_date = end_date - timedelta(days=30)
    closes: dict[str, float] = {}
    latest_days: dict[str, date] = {}
    deadline = monotonic() + engine.settings.data_provider_timeout_seconds
    with provider_deadline(deadline):
        requests = [
            BarRequest(instrument, start_date)
            for code in codes
            if (instrument := engine.get_instrument(code)) is not None
        ]
        if requests:
            for batch in engine.provider.iter_daily_bars(requests, end_date):
                for bar in batch:
                    if (
                        start_date <= bar.trade_date <= end_date
                        and bar.volume > 0
                        and math.isfinite(bar.close)
                        and bar.close >= 0
                        and bar.trade_date >= latest_days.get(bar.symbol, start_date)
                    ):
                        latest_days[bar.symbol] = bar.trade_date
                        closes[bar.symbol] = bar.close
    return closes


def _default_metadata_resolver(
    strategies: Sequence[BaseStrategy],
) -> Callable[[Sequence[str]], Mapping[str, StockMetadata]]:
    if not strategies or not hasattr(strategies[0], "engine"):
        raise StrategyResultsContractError("default metadata resolution requires a strategy engine")
    engine = strategies[0].engine
    settings = getattr(strategies[0], "settings", None)
    if settings is None:
        raise StrategyResultsContractError("default metadata resolution requires strategy settings")
    notifier = FeishuNotifier(settings, engine=engine)

    def resolve(codes: Sequence[str]) -> Mapping[str, StockMetadata]:
        requested_codes = list(codes)
        if not requested_codes:
            return {}

        names = notifier._get_stock_names(requested_codes)
        local_closes = {
            code: close
            for code in requested_codes
            if (close := _latest_local_close(engine, code)) is not None
        }
        missing_close_codes = [code for code in requested_codes if code not in local_closes]
        if missing_close_codes:
            end_date = engine.trade_date if engine.trade_date is not None else shanghai_today()
            local_closes.update(_fetch_latest_closes(engine, missing_close_codes, end_date))

        resolved: dict[str, StockMetadata] = {}
        for code in requested_codes:
            name = names.get(code)
            close = local_closes.get(code)
            if name is None or close is None:
                raise StrategyResultsContractError(
                    f"metadata is unavailable for selected code {code}"
                )
            resolved[code] = StockMetadata(name=name, close=close)
        return resolved

    return resolve


def collect_strategy_results(
    strategies: Sequence[BaseStrategy],
    *,
    metadata_resolver: Callable[[Sequence[str]], Mapping[str, StockMetadata]] | None = None,
) -> dict[str, object]:
    """Run the registered strategies, aggregate their outcomes, then enrich selections."""

    strategy_list = list(strategies)
    strategy_names = tuple(type(strategy).__name__ for strategy in strategy_list)
    if strategy_names != EXPECTED_STRATEGIES:
        raise StrategyResultsContractError(
            "strategy registry must contain the seven expected strategies in registered order"
        )

    raw_results: list[dict[str, object]] = []
    failed_strategies: list[str] = []
    strategy_errors: list[dict[str, str]] = []
    first_seen_codes: list[str] = []
    seen_codes: set[str] = set()

    for strategy, strategy_name in zip(strategy_list, EXPECTED_STRATEGIES, strict=True):
        webhook_key = getattr(strategy, "webhook_key", None)
        if not isinstance(webhook_key, str) or not webhook_key.strip():
            raise StrategyResultsContractError(f"{strategy_name} webhook_key is missing")

        logger.info("执行策略：%s", strategy_name)
        try:
            selected_value = strategy.run()
        except Exception as exc:
            failed_strategies.append(strategy_name)
            strategy_errors.append(
                {
                    "name": strategy_name,
                    "error_type": type(exc).__name__,
                    "error_message": _safe_error_message(exc),
                }
            )
            raw_results.append(
                {
                    "name": strategy_name,
                    "webhook_key": webhook_key,
                    "status": "FAILED",
                    "selected": [],
                }
            )
            logger.error("%s 执行失败 [%s]", strategy_name, type(exc).__name__)
            continue

        selected = _validate_selected_codes(selected_value, strategy_name)
        for code in selected:
            if code not in seen_codes:
                seen_codes.add(code)
                first_seen_codes.append(code)
        raw_results.append(
            {
                "name": strategy_name,
                "webhook_key": webhook_key,
                "status": "COMPLETED",
                "selected": selected,
            }
        )
        logger.info("%s 选出 %s 只股票", strategy_name, len(selected))

    metadata: Mapping[str, StockMetadata] = {}
    if first_seen_codes:
        resolver = metadata_resolver or _default_metadata_resolver(strategy_list)
        metadata = resolver(first_seen_codes)
    if not isinstance(metadata, Mapping):
        raise StrategyResultsContractError("metadata resolver must return a mapping")

    for result in raw_results:
        enriched: list[dict[str, object]] = []
        selected_codes = result.get("selected")
        if not isinstance(selected_codes, list):
            raise StrategyResultsContractError("internal selected result is not a list")
        for code in selected_codes:
            source_code = _validate_source_code(code, "selected code")
            stock_metadata = _validate_stock_metadata(metadata.get(source_code), source_code)
            enriched.append(
                {
                    "code": source_code,
                    "name": stock_metadata.name,
                    "close": stock_metadata.close,
                }
            )
        result["selected"] = enriched

    return {
        "source_schema_version": SOURCE_SCHEMA_VERSION,
        "strategies_expected": len(EXPECTED_STRATEGIES),
        "strategies_completed": len(EXPECTED_STRATEGIES) - len(failed_strategies),
        "failed_strategies": failed_strategies,
        "strategy_errors": strategy_errors,
        "strategies": raw_results,
    }


def _serialize_spool(strategy_results: Mapping[str, object]) -> str:
    if not isinstance(strategy_results, Mapping):
        raise StrategyResultsContractError("strategy results spool must be an object")
    if any(not isinstance(key, str) for key in strategy_results):
        raise StrategyResultsContractError("strategy results spool keys must be strings")
    try:
        return (
            json.dumps(
                dict(strategy_results),
                ensure_ascii=False,
                sort_keys=True,
                indent=2,
                allow_nan=False,
            )
            + "\n"
        )
    except (TypeError, ValueError, OverflowError) as exc:
        raise StrategyResultsContractError("strategy results spool is not valid JSON") from exc


def write_strategy_results_spool(
    path: Path,
    strategy_results: Mapping[str, object],
) -> Path:
    """Atomically write the source-only strategy result spool."""

    target = Path(path)
    serialized = _serialize_spool(strategy_results)
    temporary_path: Path | None = None
    open_fd: int | None = None
    try:
        target.parent.mkdir(parents=True, exist_ok=True)
        open_fd, temporary_name = tempfile.mkstemp(
            prefix=f".{target.name}.",
            suffix=".tmp",
            dir=target.parent,
        )
        temporary_path = Path(temporary_name)
        with os.fdopen(open_fd, "w", encoding="utf-8", newline="\n") as stream:
            open_fd = None
            stream.write(serialized)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary_path, target)
        temporary_path = None
    finally:
        if open_fd is not None:
            os.close(open_fd)
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)
    return target


def _reject_json_constant(value: str) -> None:
    raise ValueError(f"unsupported JSON constant: {value}")


def read_strategy_results_spool(path: Path) -> dict[str, object]:
    """Read a source spool as a JSON object without coercing malformed data."""

    target = Path(path)
    try:
        raw = target.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        raise StrategyResultsContractError("strategy results spool cannot be read") from exc
    try:
        document = json.loads(raw, parse_constant=_reject_json_constant)
    except (json.JSONDecodeError, ValueError) as exc:
        raise StrategyResultsContractError("strategy results spool is malformed JSON") from exc
    if not isinstance(document, dict):
        raise StrategyResultsContractError("strategy results spool must be an object")
    return document


def send_raw_strategy_notifications(
    strategy_results: Mapping[str, object],
    notifier: FeishuNotifier,
    *,
    private_placement_notifier: FeishuNotifier | None = None,
) -> None:
    """Send only completed non-empty selections through the legacy human channel."""

    if not isinstance(strategy_results, Mapping):
        raise StrategyResultsContractError("strategy results must be an object")
    raw_strategies = strategy_results.get("strategies")
    if not isinstance(raw_strategies, list):
        raise StrategyResultsContractError("strategy results strategies must be a list")

    for raw_strategy in raw_strategies:
        if not isinstance(raw_strategy, Mapping):
            raise StrategyResultsContractError("strategy result record must be an object")
        if raw_strategy.get("status") != "COMPLETED":
            continue
        selected = raw_strategy.get("selected")
        if not isinstance(selected, list) or not selected:
            continue
        symbols: list[str] = []
        for item in selected:
            if not isinstance(item, Mapping):
                raise StrategyResultsContractError("selected stock record must be an object")
            symbols.append(_validate_source_code(item.get("code"), "selected code"))
        strategy_name = raw_strategy.get("name")
        webhook_key = raw_strategy.get("webhook_key")
        if not isinstance(strategy_name, str) or not isinstance(webhook_key, str):
            raise StrategyResultsContractError("notification strategy metadata is incomplete")
        target = notifier
        if private_placement_notifier is not None and webhook_key == "private_placement":
            target = private_placement_notifier
        try:
            target.send(
                symbols=symbols,
                strategy_name=strategy_name,
                webhook_key=webhook_key,
            )
        except Exception as exc:
            logger.error(
                "策略通知失败 [%s]：%s",
                strategy_name,
                _safe_error_message(exc),
            )
