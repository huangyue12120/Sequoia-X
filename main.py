"""Sequoia-X V2 market data collection, screening and notification."""

import argparse
import sys
from importlib.util import find_spec
from pathlib import Path

from dotenv import load_dotenv

from sequoia_x.core.config import DATA_PROVIDERS, Settings, get_settings
from sequoia_x.core.logger import get_logger
from sequoia_x.data.engine import DataEngine
from sequoia_x.data.providers.base import ProviderError
from sequoia_x.data.selection import select_daily_engine
from sequoia_x.export import (
    collect_strategy_results,
    read_strategy_results_spool,
    send_raw_strategy_notifications,
    write_strategy_results_spool,
)
from sequoia_x.notify.feishu import FeishuNotifier
from sequoia_x.strategy.base import BaseStrategy
from sequoia_x.strategy.high_tight_flag import HighTightFlagStrategy
from sequoia_x.strategy.limit_up_shakeout import LimitUpShakeoutStrategy
from sequoia_x.strategy.ma_volume import MaVolumeStrategy
from sequoia_x.strategy.private_placement import PrivatePlacementStrategy
from sequoia_x.strategy.rps_breakout import RpsBreakoutStrategy
from sequoia_x.strategy.turtle_trade import TurtleTradeStrategy
from sequoia_x.strategy.uptrend_limit_down import UptrendLimitDownStrategy

logger = get_logger(__name__)


def build_strategies(engine: DataEngine, settings: Settings) -> list[BaseStrategy]:
    """Build the authoritative seven-strategy registry in stable order."""

    return [
        MaVolumeStrategy(engine=engine, settings=settings),
        TurtleTradeStrategy(engine=engine, settings=settings),
        HighTightFlagStrategy(engine=engine, settings=settings),
        LimitUpShakeoutStrategy(engine=engine, settings=settings),
        UptrendLimitDownStrategy(engine=engine, settings=settings),
        RpsBreakoutStrategy(engine=engine, settings=settings),
        PrivatePlacementStrategy(engine=engine, settings=settings),
    ]


def _run_daily(
    settings: Settings,
    *,
    output_path: Path | None = None,
) -> dict[str, object] | None:
    only = settings.data_provider if output_path is not None else None
    engine = select_daily_engine(settings, only=only)
    if engine is None:
        if output_path is not None:
            raise ProviderError("休市，无法生成完整策略结果")
        return None
    strategy_results = collect_strategy_results(build_strategies(engine, settings))
    if output_path is not None:
        write_strategy_results_spool(output_path, strategy_results)
        logger.info("策略结果已写入 source JSON spool")
    elif settings.send_raw_strategy_messages:
        send_raw_strategy_notifications(
            strategy_results,
            FeishuNotifier(settings, engine=engine),
            private_placement_notifier=FeishuNotifier(
                settings, engine=engine, show_market_source=False
            ),
        )
    else:
        logger.info("SEND_RAW_STRATEGY_MESSAGES=false，跳过原始飞书通知")
    return strategy_results


def main() -> None:
    parser = argparse.ArgumentParser(description="Sequoia-X V2 选股系统")
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--backfill", action="store_true", help="回填指定行情源的历史日 K")
    modes.add_argument("--sync-only", action="store_true", help="仅更新指定行情源的数据库")
    modes.add_argument(
        "--strategy-results-output",
        type=Path,
        help="将聚合策略结果写入 source JSON spool（供根项目 adapter 使用）",
    )
    modes.add_argument(
        "--notify-raw-strategy-results",
        type=Path,
        help="仅从已有 source JSON spool 发送逐策略飞书通知",
    )
    parser.add_argument(
        "--data-provider",
        choices=DATA_PROVIDERS,
        help="覆盖回填或仅同步时的行情源",
    )
    args = parser.parse_args()
    if args.data_provider is not None and not (args.backfill or args.sync_only):
        parser.error("--data-provider 只能和 --backfill 或 --sync-only 一起使用")

    try:
        load_dotenv()
        settings = get_settings()
        logger.info("Sequoia-X V2 启动")

        if args.notify_raw_strategy_results is not None:
            strategy_results = read_strategy_results_spool(args.notify_raw_strategy_results)
            if settings.send_raw_strategy_messages:
                send_raw_strategy_notifications(
                    strategy_results, FeishuNotifier(settings)
                )
                logger.info("source 策略结果原始飞书通知完成")
            else:
                logger.info("SEND_RAW_STRATEGY_MESSAGES=false，跳过原始飞书通知")
            return

        if args.backfill or args.sync_only or args.strategy_results_output is not None:
            source = settings.data_provider if args.data_provider is None else args.data_provider
            enabled = [source]
        else:
            source = settings.data_provider
            enabled = settings.provider_order()

        if "tushare" in enabled:
            settings.require_tushare_token()
        if "tickflow" in enabled and find_spec("tickflow") is None:
            raise ValueError("缺少 TickFlow 依赖，请运行 uv sync --locked")

        if args.backfill:
            engine = DataEngine(settings, args.data_provider)
            count = engine.backfill()
            logger.info("Sequoia-X V2 回填模式运行完成，写入 %d 条行情", count)
            return
        if args.sync_only:
            select_daily_engine(settings, only=source)
            return

        _run_daily(settings, output_path=args.strategy_results_output)
    except Exception:
        logger.exception("主流程发生未捕获异常，程序终止")
        sys.exit(1)

    logger.info("Sequoia-X V2 运行完成")


if __name__ == "__main__":
    main()
