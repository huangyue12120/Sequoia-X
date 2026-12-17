import json
import sys
from datetime import date, timedelta
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from sequoia_x.data.providers.base import BarRequest, DailyBar, Instrument
from sequoia_x.export import (
    EXPECTED_STRATEGIES,
    StockMetadata,
    StrategyResultsContractError,
    collect_strategy_results,
    read_strategy_results_spool,
    send_raw_strategy_notifications,
    write_strategy_results_spool,
)
from sequoia_x.strategy.base import BaseStrategy
from sequoia_x.strategy.private_placement import PrivatePlacementStrategy
from sequoia_x.strategy.rps_breakout import RpsBreakoutStrategy


def _fake_strategy(name: str, selected: object, *, error: Exception | None = None):
    def run(self):
        if error is not None:
            raise error
        return selected

    strategy_type = type(
        name,
        (BaseStrategy,),
        {"__module__": __name__, "webhook_key": name.removesuffix("Strategy").lower(), "run": run},
    )
    return strategy_type.__new__(strategy_type)


def _strategies(*, failed_index: int | None = None) -> list[BaseStrategy]:
    selections = [
        ["600519", "000858"],
        ["600519"],
        [],
        ["300750"],
        [],
        ["000858"],
        ["600036"],
    ]
    return [
        _fake_strategy(
            name,
            selections[index],
            error=RuntimeError("synthetic source failure") if index == failed_index else None,
        )
        for index, name in enumerate(EXPECTED_STRATEGIES)
    ]


def _metadata(codes):
    prices = {
        "600519": StockMetadata("贵州茅台", 1500.0),
        "000858": StockMetadata("五粮液", 145.5),
        "300750": StockMetadata("宁德时代", 190.25),
        "600036": StockMetadata("招商银行", 35.6),
    }
    return {code: prices[code] for code in codes}


def test_collector_runs_all_seven_then_resolves_metadata_and_keeps_empty_success() -> None:
    events: list[str] = []
    strategies = _strategies()
    original_runs = []
    for strategy in strategies:
        original_run = strategy.run

        def tracked_run(original_run=original_run, strategy=strategy):
            original_runs.append(type(strategy).__name__)
            return original_run()

        strategy.run = tracked_run  # type: ignore[method-assign]

    def resolver(codes):
        events.append("resolver")
        assert tuple(original_runs) == EXPECTED_STRATEGIES
        assert codes == ["600519", "000858", "300750", "600036"]
        return _metadata(codes)

    results = collect_strategy_results(strategies, metadata_resolver=resolver)

    assert events == ["resolver"]
    assert results["strategies_expected"] == 7
    assert results["strategies_completed"] == 7
    assert results["failed_strategies"] == []
    assert results["strategy_errors"] == []
    assert [item["name"] for item in results["strategies"]] == list(EXPECTED_STRATEGIES)
    assert results["strategies"][2]["status"] == "COMPLETED"
    assert results["strategies"][2]["selected"] == []
    assert results["strategies"][0]["selected"][0] == {
        "code": "600519",
        "name": "贵州茅台",
        "close": 1500.0,
    }


def test_default_metadata_uses_active_provider_and_selected_trading_day() -> None:
    selected_day = date(2026, 12, 7)
    instrument = Instrument("600519", "SH", "贵州茅台")
    provider = Mock()
    provider.iter_daily_bars.return_value = [
        [
            DailyBar("600519", selected_day + timedelta(days=1), 3, 3, 3, 3, 100, 300),
            DailyBar("600519", selected_day, 2, 2, 2, 2, 100, 200),
            DailyBar("600519", selected_day - timedelta(days=1), 1, 1, 1, 1, 100, 100),
        ]
    ]
    strategies = [_fake_strategy(name, ["600519"]) for name in EXPECTED_STRATEGIES]
    strategies[0].engine = SimpleNamespace(
        settings=SimpleNamespace(data_provider_timeout_seconds=240),
        trade_date=selected_day,
        provider=provider,
        get_instrument=Mock(return_value=instrument),
        get_ohlcv=Mock(return_value=None),
    )

    results = collect_strategy_results(strategies)

    provider.iter_daily_bars.assert_called_once_with(
        [BarRequest(instrument, selected_day - timedelta(days=30))],
        selected_day,
    )
    assert results["strategies"][0]["selected"] == [
        {"code": "600519", "name": "贵州茅台", "close": 2}
    ]


def test_collector_records_one_strategy_failure_and_continues() -> None:
    results = collect_strategy_results(
        _strategies(failed_index=3),
        metadata_resolver=_metadata,
    )

    assert results["strategies_completed"] == 6
    assert results["failed_strategies"] == ["LimitUpShakeoutStrategy"]
    assert results["strategy_errors"] == [
        {
            "name": "LimitUpShakeoutStrategy",
            "error_type": "RuntimeError",
            "error_message": "synthetic source failure",
        }
    ]
    assert results["strategies"][3]["status"] == "FAILED"
    assert results["strategies"][3]["selected"] == []
    assert results["strategies"][6]["status"] == "COMPLETED"


@pytest.mark.parametrize(
    "bad_strategies",
    [
        [],
        _strategies()[:-1],
        [_fake_strategy("DuplicateStrategy", [])] + _strategies()[1:],
    ],
)
def test_collector_rejects_missing_or_wrong_registry(bad_strategies) -> None:
    with pytest.raises(StrategyResultsContractError):
        collect_strategy_results(bad_strategies, metadata_resolver=_metadata)


def test_collector_rejects_invalid_strategy_return_instead_of_marking_false_success() -> None:
    strategies = _strategies()
    strategies[0].run = lambda: ["600519.SH"]  # type: ignore[method-assign]

    with pytest.raises(StrategyResultsContractError):
        collect_strategy_results(strategies, metadata_resolver=_metadata)


@pytest.mark.parametrize(
    "resolver",
    [
        lambda codes: {},
        lambda codes: {codes[0]: {"name": "not-a-StockMetadata", "close": 1.0}},
        lambda codes: {codes[0]: StockMetadata("", 1.0)},
        lambda codes: {codes[0]: StockMetadata("坏收盘", float("nan"))},
    ],
)
def test_collector_rejects_missing_or_invalid_metadata(resolver) -> None:
    with pytest.raises(StrategyResultsContractError):
        collect_strategy_results(_strategies(), metadata_resolver=resolver)


def test_spool_round_trip_is_stable_and_utf8(tmp_path: Path) -> None:
    results = collect_strategy_results(_strategies(), metadata_resolver=_metadata)
    path = tmp_path / "nested" / "strategy_results.json"

    write_strategy_results_spool(path, results)
    first_bytes = path.read_bytes()
    write_strategy_results_spool(path, results)

    assert path.read_bytes() == first_bytes
    assert read_strategy_results_spool(path) == results
    assert "贵州茅台" in path.read_text(encoding="utf-8")
    assert list(path.parent.iterdir()) == [path]


def test_spool_reader_rejects_malformed_or_non_object_json(tmp_path: Path) -> None:
    path = tmp_path / "strategy_results.json"
    path.write_text("[]", encoding="utf-8")
    with pytest.raises(StrategyResultsContractError):
        read_strategy_results_spool(path)
    path.write_text("{not-json", encoding="utf-8")
    with pytest.raises(StrategyResultsContractError):
        read_strategy_results_spool(path)


class _Notifier:
    def __init__(self) -> None:
        self.calls: list[dict[str, object]] = []

    def send(self, **kwargs: object) -> None:
        self.calls.append(kwargs)


def test_raw_notifications_only_use_completed_non_empty_strategy_results() -> None:
    results = collect_strategy_results(_strategies(failed_index=3), metadata_resolver=_metadata)
    notifier = _Notifier()

    send_raw_strategy_notifications(results, notifier)  # type: ignore[arg-type]

    assert [call["strategy_name"] for call in notifier.calls] == [
        "MaVolumeStrategy",
        "TurtleTradeStrategy",
        "RpsBreakoutStrategy",
        "PrivatePlacementStrategy",
    ]
    assert notifier.calls[0]["symbols"] == ["600519", "000858"]
    assert notifier.calls[0]["webhook_key"] == "mavolume"


def test_spool_payload_is_json_serializable() -> None:
    results = collect_strategy_results(_strategies(), metadata_resolver=_metadata)
    assert json.loads(json.dumps(results, ensure_ascii=False)) == results


def test_rps_database_failure_propagates_to_the_aggregator_boundary() -> None:
    strategy = RpsBreakoutStrategy(
        engine=type("Engine", (), {"db_path": "fixture.db"})(), settings=None
    )

    with patch("sequoia_x.strategy.rps_breakout.sqlite3.connect", side_effect=RuntimeError("db")):
        with pytest.raises(RuntimeError, match="db"):
            strategy.run()


def test_private_placement_data_source_failure_propagates_to_the_aggregator_boundary() -> None:
    akshare = ModuleType("akshare")
    akshare.stock_qbzf_em = lambda: (_ for _ in ()).throw(RuntimeError("akshare"))
    strategy = PrivatePlacementStrategy(engine=None, settings=None)

    with patch.dict(sys.modules, {"akshare": akshare}):
        with pytest.raises(RuntimeError, match="akshare"):
            strategy.run()
