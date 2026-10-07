"""主程序入口属性测试。"""

import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from hypothesis import given
from hypothesis import settings as h_settings
from hypothesis import strategies as st

# 预先导入 main 模块，避免在 @given 循环中重复导入
import main as main_module
from sequoia_x.core.config import Settings


# Feature: sequoia-x-v2, Property 13: 主程序异常以非零退出码终止
@given(error_msg=st.text(min_size=1, max_size=100))
@h_settings(max_examples=30, deadline=None)
def test_main_exits_nonzero_on_exception(error_msg: str) -> None:
    """属性 13：main() 中任意未捕获异常应导致 sys.exit(1)。"""
    # patch main 模块中直接引用的 get_settings
    with patch.object(main_module, "get_settings", side_effect=RuntimeError(error_msg)):
        with pytest.raises(SystemExit) as exc_info:
            main_module.main()
        assert exc_info.value.code != 0


def _settings(*, send_raw: bool = False) -> Settings:
    return Settings(
        _env_file=None,
        db_path="data/test.db",
        feishu_webhook_url="https://example.com/hook",
        send_raw_strategy_messages=send_raw,
    )


def test_build_strategies_keeps_the_authoritative_order_and_webhook_keys() -> None:
    strategies = main_module.build_strategies(object(), object())

    assert [type(strategy).__name__ for strategy in strategies] == [
        "MaVolumeStrategy",
        "TurtleTradeStrategy",
        "HighTightFlagStrategy",
        "LimitUpShakeoutStrategy",
        "UptrendLimitDownStrategy",
        "RpsBreakoutStrategy",
        "PrivatePlacementStrategy",
    ]
    assert [strategy.webhook_key for strategy in strategies] == [
        "ma_volume",
        "turtle",
        "flag",
        "shakeout",
        "limit_down",
        "rps",
        "private_placement",
    ]


def test_main_writes_aggregated_spool_without_raw_notification(tmp_path: Path) -> None:
    output = tmp_path / "strategy-results.json"
    settings = _settings()
    engine = MagicMock()
    engine.sync_today_bulk.return_value = 0
    strategies = [object()]
    aggregate = {"strategies_expected": 7}

    with (
        patch.object(main_module, "get_settings", return_value=settings),
        patch.object(main_module, "DataEngine", return_value=engine) as engine_factory,
        patch.object(main_module, "build_strategies", return_value=strategies),
        patch.object(main_module, "collect_strategy_results", return_value=aggregate),
        patch.object(main_module, "write_strategy_results_spool") as write_spool,
        patch.object(main_module, "send_raw_strategy_notifications") as send_notifications,
        patch.object(sys, "argv", ["main.py", "--strategy-results-output", str(output)]),
    ):
        main_module.main()

    engine_factory.assert_called_once_with(settings)
    write_spool.assert_called_once_with(output, aggregate)
    send_notifications.assert_not_called()


def test_main_notify_only_reads_spool_and_honors_enabled_switch(tmp_path: Path) -> None:
    spool = tmp_path / "strategy-results.json"
    settings = _settings(send_raw=True)
    aggregate = {"strategies": []}

    with (
        patch.object(main_module, "get_settings", return_value=settings),
        patch.object(main_module, "DataEngine") as engine_factory,
        patch.object(main_module, "read_strategy_results_spool", return_value=aggregate),
        patch.object(main_module, "FeishuNotifier") as notifier_factory,
        patch.object(main_module, "send_raw_strategy_notifications") as send_notifications,
        patch.object(sys, "argv", ["main.py", "--notify-raw-strategy-results", str(spool)]),
    ):
        main_module.main()

    engine_factory.assert_not_called()
    notifier_factory.assert_called_once_with(settings)
    send_notifications.assert_called_once_with(aggregate, notifier_factory.return_value)


def test_sync_only_does_not_construct_strategies_or_notifier() -> None:
    engine = MagicMock()
    with (
        patch.object(main_module, "get_settings", return_value=_settings(send_raw=True)),
        patch.object(main_module, "DataEngine", return_value=engine),
        patch.object(main_module, "build_strategies") as strategies,
        patch.object(main_module, "FeishuNotifier") as notifier,
        patch.object(sys, "argv", ["main.py", "--sync-only"]),
    ):
        main_module.main()
    engine.sync_today_bulk.assert_called_once_with()
    strategies.assert_not_called()
    notifier.assert_not_called()


@pytest.mark.parametrize(
    "mode", ["--backfill", "--strategy-results-output", "--notify-raw-strategy-results"]
)
def test_sync_only_is_exclusive(mode: str) -> None:
    arguments = ["main.py", "--sync-only", mode]
    if mode != "--backfill":
        arguments.append("unused.json")
    with patch.object(sys, "argv", arguments), pytest.raises(SystemExit) as error:
        main_module.main()
    assert error.value.code == 2


def test_sync_only_failure_exits_nonzero() -> None:
    engine = MagicMock()
    engine.sync_today_bulk.side_effect = RuntimeError("synthetic failure")
    with (
        patch.object(main_module, "get_settings", return_value=_settings()),
        patch.object(main_module, "DataEngine", return_value=engine),
        patch.object(sys, "argv", ["main.py", "--sync-only"]),
        pytest.raises(SystemExit) as error,
    ):
        main_module.main()
    assert error.value.code == 1
