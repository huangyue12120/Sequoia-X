"""Sequoia-X V2 主程序入口。

两种运行模式：
  python main.py               # 日常模式：8进程增量补数据 + 跑策略 + 飞书推送（2~3分钟）
  python main.py --backfill    # 回填模式：baostock 拉全市场历史K线（首次/补数据用，约12分钟）
"""

import argparse
import socket
import sys
from pathlib import Path

from dotenv import load_dotenv

from sequoia_x.core.config import Settings, get_settings
from sequoia_x.core.logger import get_logger
from sequoia_x.data.engine import DataEngine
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

load_dotenv()
socket.setdefaulttimeout(10.0)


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


def main() -> None:
    parser = argparse.ArgumentParser(description="Sequoia-X V2 选股系统")
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument(
        "--backfill",
        action="store_true",
        help="回填模式：通过 baostock 拉取全市场历史 K 线（约12分钟）",
    )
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
    modes.add_argument("--sync-only", action="store_true", help="仅同步行情，不计算策略或发送通知")
    args = parser.parse_args()

    try:
        # 1. 初始化配置
        settings = get_settings()

        # 2. 初始化日志
        logger = get_logger(__name__)
        logger.info("Sequoia-X V2 启动")

        if args.notify_raw_strategy_results is not None:
            strategy_results = read_strategy_results_spool(args.notify_raw_strategy_results)
            if settings.send_raw_strategy_messages:
                notifier = FeishuNotifier(settings)
                send_raw_strategy_notifications(strategy_results, notifier)
                logger.info("source 策略结果原始飞书通知完成")
            else:
                logger.info("SEND_RAW_STRATEGY_MESSAGES=false，跳过原始飞书通知")
            return

        # 3. 初始化数据引擎
        engine = DataEngine(settings)

        if args.backfill:
            # ── 回填模式：单线程保守拉历史 K 线，自动多轮重跑 ──
            logger.info("进入回填模式...")
            all_symbols = engine.get_all_symbols()
            engine.backfill(all_symbols)
            logger.info("Sequoia-X V2 回填模式运行完成")
            return

        # ── 日常模式：单次 API 补今天 + 策略 + 推送 ──
        logger.info("开始拉取最新快照...")
        count = engine.sync_today_bulk()
        logger.info(f"快照同步完成，写入 {count} 只股票")
        if args.sync_only:
            return

        # 4. 策略列表（新增策略在此追加即可）并统一收集结果
        strategies = build_strategies(engine, settings)
        strategy_results = collect_strategy_results(strategies)

        if args.strategy_results_output is not None:
            write_strategy_results_spool(args.strategy_results_output, strategy_results)
            logger.info("策略结果已写入 source JSON spool")
        elif settings.send_raw_strategy_messages:
            notifier = FeishuNotifier(settings)
            send_raw_strategy_notifications(strategy_results, notifier)
        else:
            logger.info("SEND_RAW_STRATEGY_MESSAGES=false，跳过原始飞书通知")

    except Exception:
        try:
            _logger = get_logger(__name__)
            _logger.exception("主流程发生未捕获异常，程序终止")
        except Exception:
            import traceback

            traceback.print_exc()
        sys.exit(1)

    logger.info("Sequoia-X V2 运行完成")


if __name__ == "__main__":
    main()
