#!/usr/bin/env python3
"""
Polymarket V8.1 (2026-03-29)
基于 V8.1:
✅ TP 止盈价 0.65
✅ SL 触发逻辑：两次价格低于 0.35 才触发
✅ TP/SL 成交后强制撤销另一边 BUY 挂单
✅ 移除最后60秒紧急止损
"""

import os
import atexit
import signal
import json
import time
import asyncio
import threading
import websockets
import logging
import requests
from datetime import datetime
from pathlib import Path
from dataclasses import dataclass
from typing import Dict, Set, Optional

LOCK_DIR = Path(__file__).parent / "state"
LOCK_DIR.mkdir(exist_ok=True)

def acquire_single_instance_lock(name: str):
    lock_path = LOCK_DIR / f"{name}.pid"
    pid = os.getpid()
    if lock_path.exists():
        try:
            old_pid = int(lock_path.read_text().strip())
            if old_pid != pid:
                try:
                    os.kill(old_pid, 0)
                    print(f"⛔ 已有实例在运行: {name} pid={old_pid}", flush=True)
                    raise SystemExit(1)
                except ProcessLookupError:
                    pass
        except Exception:
            pass
    lock_path.write_text(str(pid))
    def _cleanup(*args):
        try:
            if lock_path.exists() and lock_path.read_text().strip() == str(pid):
                lock_path.unlink()
        except Exception:
            pass
        if args:
            raise SystemExit(0)
    atexit.register(_cleanup)
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, _cleanup)
    return lock_path

# ===================== 飞书通知 =====================
NOTIFICATION_FILE = Path(__file__).parent / "notifications.json"

def send_feishu_notification(message: str, msg_type: str = "info"):
    """发送飞书通知 - 写入文件由 agent 处理
    msg_type: info/success/warning/error
    """
    try:
        notification = {
            "timestamp": datetime.now().isoformat(),
            "message": message,
            "type": "v8.1_trading",
            "msg_type": msg_type
        }
        notifications = []
        if NOTIFICATION_FILE.exists():
            try:
                with open(NOTIFICATION_FILE, "r", encoding="utf-8") as f:
                    notifications = json.load(f)
            except:
                pass
        notifications.append(notification)
        notifications = notifications[-200:]  # 保留最近200条
        with open(NOTIFICATION_FILE, "w", encoding="utf-8") as f:
            json.dump(notifications, f, ensure_ascii=False, indent=2)
        log(f"📱 通知已记录 [{msg_type}]: {message[:50]}...")
    except Exception as e:
        log(f"⚠️ 通知记录失败: {e}")

class NotificationFormatter:
    """通知格式化工具"""
    
    @staticmethod
    def format_entry(market_id: str, side: str, price: float, size: float) -> str:
        """入场通知"""
        return f"""🎯 【V8.1 入场】
━━━━━━━━━━━━━━━━━━━━
📊 市场: {market_id[:25]}...
🎲 方向: {side}
💰 价格: ${price:.2f}
📦 数量: {size} shares
⏰ 时间: {datetime.now().strftime('%H:%M:%S')}
━━━━━━━━━━━━━━━━━━━━
状态: 已挂 BUY 单，等待成交"""
    
    @staticmethod
    def format_buy_filled(market_id: str, side: str, price: float, size: float, pnl_preview: str = "") -> str:
        """买入成交通知"""
        pnl_line = f"\n💵 预期盈亏: {pnl_preview}" if pnl_preview else ""
        return f"""💥 【V8.1 买入成交】
━━━━━━━━━━━━━━━━━━━━
📊 市场: {market_id[:25]}...
🎲 方向: {side}
💰 成交价: ${price:.2f}
📦 成交数量: {size} shares{pnl_line}
⏰ 成交时间: {datetime.now().strftime('%H:%M:%S')}
━━━━━━━━━━━━━━━━━━━━
下一步: 自动挂 TP @{CONFIG['tp_price']} / 监控 SL 触发"""
    
    @staticmethod
    def format_tp_filled(market_id: str, side: str, tp_price: float, profit: float, total_tp: int) -> str:
        """止盈成交通知"""
        return f"""🎯 【V8.1 止盈完成】✅
━━━━━━━━━━━━━━━━━━━━
📊 市场: {market_id[:25]}...
🎲 方向: {side}
💰 止盈价: ${tp_price:.2f}
📈 本次利润: +${profit:.2f}
📊 累计止盈: {total_tp} 次
⏰ 成交时间: {datetime.now().strftime('%H:%M:%S')}
━━━━━━━━━━━━━━━━━━━━
✨ 已撤销另一边 BUY 挂单"""
    
    @staticmethod
    def format_sl_filled(market_id: str, side: str, sl_price: float, loss: float, total_sl: int) -> str:
        """止损成交通知"""
        return f"""🛑 【V8.1 止损完成】⚠️
━━━━━━━━━━━━━━━━━━━━
📊 市场: {market_id[:25]}...
🎲 方向: {side}
💰 止损价: ${sl_price:.2f}
📉 本次亏损: -${loss:.2f}
📊 累计止损: {total_sl} 次
⏰ 成交时间: {datetime.now().strftime('%H:%M:%S')}
━━━━━━━━━━━━━━━━━━━━
🛡️ 已撤销另一边 BUY 挂单"""
    
    @staticmethod
    def format_arbitrage(market_id: str, profit: float, total_arb: int) -> str:
        """双边套利通知"""
        return f"""💰 【V8.1 双边套利完成】🎉
━━━━━━━━━━━━━━━━━━━━
📊 市场: {market_id[:25]}...
💵 套利利润: +${profit:.2f}
📈 累计套利: {total_arb} 次
⏰ 完成时间: {datetime.now().strftime('%H:%M:%S')}
━━━━━━━━━━━━━━━━━━━━
✨ YES/NO 双边同时成交，无风险套利"""
    
    @staticmethod
    def format_sl_trigger(market_id: str, side: str, price: float, trigger_price: float, count: int) -> str:
        """SL 触发预警"""
        return f"""⚠️ 【V8.1 止损触发预警】
━━━━━━━━━━━━━━━━━━━━
📊 市场: {market_id[:25]}...
🎲 方向: {side}
📉 当前价格: ${price:.2f}
🚨 触发线: ${trigger_price:.2f}
🔢 触发次数: {count}/2
⏰ 时间: {datetime.now().strftime('%H:%M:%S')}
━━━━━━━━━━━━━━━━━━━━
再触发 1 次将执行止损"""
    
    @staticmethod
    def format_daily_report(stats) -> str:
        """每日统计报告"""
        total = stats.scene1_count + stats.scene2_count + stats.scene3_count
        total_pnl = stats.scene1_profit + stats.scene2_profit - stats.scene3_loss
        pnl_emoji = "📈" if total_pnl >= 0 else "📉"
        
        return f"""📊 【V8.1 交易日报】
━━━━━━━━━━━━━━━━━━━━
📅 时间: {datetime.now().strftime('%Y-%m-%d %H:%M')}
━━━━━━━━━━━━━━━━━━━━
💰 总盈亏: {pnl_emoji} ${total_pnl:.2f}
📊 总交易: {total} 场
━━━━━━━━━━━━━━━━━━━━
🎯 止盈: {stats.scene1_count} 次 | +${stats.scene1_profit:.2f}
💰 套利: {stats.scene2_count} 次 | +${stats.scene2_profit:.2f}
🛑 止损: {stats.scene3_count} 次 | -${stats.scene3_loss:.2f}
━━━━━━━━━━━━━━━━━━━━
胜率: {(stats.scene1_count + stats.scene2_count) / max(total, 1) * 100:.1f}%"""

# ===================== 配置 =====================
ENV_PATH = Path(__file__).parent / "config" / ".env"
if ENV_PATH.exists():
    with open(ENV_PATH) as f:
        for line in f:
            if "=" in line and not line.startswith("#"):
                k, v = line.split("=", 1)
                os.environ[k] = v.strip()

_INSTANCE_LOCK = acquire_single_instance_lock("v8_1")

CONFIG = {
    "entry_price": 0.30,
    "entry_size": 10,
    "tp_price": 0.55,         # ✅ 改为 0.55
    "sl_price": 0.20,
    "sl_trigger_price": 0.30,
    "sl_trigger_count": 2,    # ✅ 两次触发
    "entry_retry_count": 3,   # ✅ 入场整组重挂次数
    "entry_retry_delay": 1.5, # ✅ 入场整组重挂间隔（秒）
    "min_protect_size": 5,    # ✅ 小于最小卖单量时不挂保护单
    "poll_price_interval": 10, # ✅ 轮询价格兜底节流（秒）
    "loop_interval": 5,
    "ws_retry_delay": 5,
    "max_cancel_retries": 10,
    "tp_sl_retry_delays": [0.2, 0.5, 1.0, 1.5, 2.0],
    "aggressive_cancel_rounds": 8,
    "aggressive_cancel_interval": 0.8,
    "aggressive_cancel_quiet_rounds": 2,
}

LOG_FILE = Path(__file__).parent / "logs" / f"v8_1_{datetime.now():%Y%m%d_%H%M%S}.log"
LOG_FILE.parent.mkdir(exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(message)s",
    datefmt="%H:%M:%S",
    handlers=[logging.FileHandler(LOG_FILE), logging.StreamHandler()],
)
logger = logging.getLogger(__name__)
log = logger.info

def log_report(msg: str):
    print(msg, flush=True)
    with open(LOG_FILE, "a", encoding="utf-8") as f:
        f.write(msg + "\n")

# ===================== 统计 =====================
class Stats:
    """交易统计"""
    def __init__(self):
        self.scene1_count = 0
        self.scene1_profit = 0.0
        self.scene2_count = 0
        self.scene2_profit = 0.0
        self.scene3_count = 0
        self.scene3_loss = 0.0
        self.last_report = time.time()

    def report(self) -> str:
        total = self.scene1_count + self.scene2_count + self.scene3_count
        total_pnl = self.scene1_profit + self.scene2_profit - self.scene3_loss
        return f"""
📊 V8.1 (TP=0.55, SL触发=2次<0.3)
累计 {total} 场 | 总盈亏: ${total_pnl:.2f}
🎯 止盈: {self.scene1_count} 次 | +${self.scene1_profit:.2f}
💰 套利: {self.scene2_count} 次 | +${self.scene2_profit:.2f}
🛑 止损: {self.scene3_count} 次 | -${self.scene3_loss:.2f}
""".rstrip()

# ===================== 通知格式化 =====================
class NotificationFormatter:
    """飞书通知格式化工具"""

    @staticmethod
    def format_entry(market_id: str, side: str, price: float, size: float) -> str:
        """入场通知"""
        return f"""🎯 【V8.1 入场】
━━━━━━━━━━━━━━━━━━━━
📊 市场: {market_id[:25]}...
🎲 方向: {side}
💰 价格: ${price:.2f}
📦 数量: {size} shares
⏰ 时间: {datetime.now().strftime('%H:%M:%S')}
━━━━━━━━━━━━━━━━━━━━
状态: 已挂 BUY 单，等待成交"""

    @staticmethod
    def format_buy_filled(market_id: str, side: str, price: float, size: float, pnl_preview: str = "") -> str:
        """买入成交通知"""
        pnl_line = f"\n💵 预期盈亏: {pnl_preview}" if pnl_preview else ""
        return f"""💥 【V8.1 买入成交】
━━━━━━━━━━━━━━━━━━━━
📊 市场: {market_id[:25]}...
🎲 方向: {side}
💰 成交价: ${price:.2f}
📦 成交数量: {size} shares{pnl_line}
⏰ 成交时间: {datetime.now().strftime('%H:%M:%S')}
━━━━━━━━━━━━━━━━━━━━
下一步: 自动挂 TP @0.55 / 监控 SL 触发"""

    @staticmethod
    def format_tp_filled(market_id: str, side: str, tp_price: float, profit: float, total_tp: int) -> str:
        """止盈成交通知"""
        return f"""🎯 【V8.1 止盈完成】✅
━━━━━━━━━━━━━━━━━━━━
📊 市场: {market_id[:25]}...
🎲 方向: {side}
💰 止盈价: ${tp_price:.2f}
📈 本次利润: +${profit:.2f}
📊 累计止盈: {total_tp} 次
⏰ 成交时间: {datetime.now().strftime('%H:%M:%S')}
━━━━━━━━━━━━━━━━━━━━
✨ 已撤销另一边 BUY 挂单"""

    @staticmethod
    def format_sl_filled(market_id: str, side: str, sl_price: float, loss: float, total_sl: int) -> str:
        """止损成交通知"""
        return f"""🛑 【V8.1 止损完成】⚠️
━━━━━━━━━━━━━━━━━━━━
📊 市场: {market_id[:25]}...
🎲 方向: {side}
💰 止损价: ${sl_price:.2f}
📉 本次亏损: -${loss:.2f}
📊 累计止损: {total_sl} 次
⏰ 成交时间: {datetime.now().strftime('%H:%M:%S')}
━━━━━━━━━━━━━━━━━━━━
🛡️ 已撤销另一边 BUY 挂单"""

    @staticmethod
    def format_arbitrage(market_id: str, profit: float, total_arb: int) -> str:
        """双边套利通知"""
        return f"""💰 【V8.1 双边套利完成】🎉
━━━━━━━━━━━━━━━━━━━━
📊 市场: {market_id[:25]}...
💵 套利利润: +${profit:.2f}
📈 累计套利: {total_arb} 次
⏰ 完成时间: {datetime.now().strftime('%H:%M:%S')}
━━━━━━━━━━━━━━━━━━━━
✨ YES/NO 双边同时成交，无风险套利"""

    @staticmethod
    def format_sl_trigger(market_id: str, side: str, price: float, trigger_price: float, count: int) -> str:
        """SL 触发预警"""
        return f"""⚠️ 【V8.1 止损触发预警】
━━━━━━━━━━━━━━━━━━━━
📊 市场: {market_id[:25]}...
🎲 方向: {side}
📉 当前价格: ${price:.2f}
🚨 触发线: ${trigger_price:.2f}
🔢 触发次数: {count}/2
⏰ 时间: {datetime.now().strftime('%H:%M:%S')}
━━━━━━━━━━━━━━━━━━━━
再触发 1 次将执行止损"""

    @staticmethod
    def format_daily_report(stats: Stats) -> str:
        """每日统计报告"""
        total = stats.scene1_count + stats.scene2_count + stats.scene3_count
        total_pnl = stats.scene1_profit + stats.scene2_profit - stats.scene3_loss
        pnl_emoji = "📈" if total_pnl >= 0 else "📉"

        return f"""📊 【V8.1 交易日报】
━━━━━━━━━━━━━━━━━━━━
📅 时间: {datetime.now().strftime('%Y-%m-%d %H:%M')}
━━━━━━━━━━━━━━━━━━━━
💰 总盈亏: {pnl_emoji} ${total_pnl:.2f}
📊 总交易: {total} 场
━━━━━━━━━━━━━━━━━━━━
🎯 止盈: {stats.scene1_count} 次 | +${stats.scene1_profit:.2f}
💰 套利: {stats.scene2_count} 次 | +${stats.scene2_profit:.2f}
🛑 止损: {stats.scene3_count} 次 | -${stats.scene3_loss:.2f}
━━━━━━━━━━━━━━━━━━━━
胜率: {(stats.scene1_count + stats.scene2_count) / max(total, 1) * 100:.1f}%"""

# ===================== 状态 =====================
class PosState:
    PENDING = "PENDING"
    TP_PLACED = "TP_PLACED"
    SL_PLACED = "SL_PLACED"
    HEDGED = "HEDGED"
    CLOSED = "CLOSED"

# ===================== 持仓 =====================
@dataclass
class Position:
    market_id: str
    market_end_ts: int
    yes_token: str
    no_token: str
    yes_buy_order: str = ""
    no_buy_order: str = ""
    yes_sell_order: str = ""
    no_sell_order: str = ""
    yes_filled: bool = False
    no_filled: bool = False
    yes_filled_size: float = 0.0
    no_filled_size: float = 0.0
    entry_size: float = 0.0
    state: str = PosState.PENDING
    exit_reason: str = ""
    pending_close_pnl: float = 0.0
    # ✅ SL 触发计数
    sl_trigger_count: int = 0
    last_sl_check_price: float = 0.0
    last_poll_ts: float = 0.0

    def open_side(self) -> Optional[str]:
        if self.yes_filled and not self.no_filled:
            return "YES"
        if self.no_filled and not self.yes_filled:
            return "NO"
        return None

    def is_single_exposure(self) -> bool:
        return (self.yes_filled and not self.no_filled) or (self.no_filled and not self.yes_filled)

    def has_both_filled(self) -> bool:
        return self.yes_filled and self.no_filled

# ===================== CLOB 客户端 =====================
class ClobClient:
    def __init__(self):
        from py_clob_client.client import ClobClient as Clob
        self.pk = os.getenv("PRIVATE_KEY", "")
        self.funder = os.getenv("FUNDER_ADDRESS", "")
        self.client = Clob(
            host="https://clob.polymarket.com",
            key=self.pk,
            chain_id=137,
            funder=self.funder,
            signature_type=2,
        )
        creds = self.client.create_or_derive_api_creds()
        self.client.set_api_creds(creds)
        self.api_key = creds.api_key
        self.api_secret = creds.api_secret
        self.api_passphrase = creds.api_passphrase
        log("✅ V8.1 CLOB 就绪")

    def place_order(self, token_id: str, price: float, size: float, side: str) -> dict:
        from py_clob_client.clob_types import OrderArgs
        from py_clob_client.order_builder.constants import BUY, SELL
        try:
            side_const = BUY if side == "BUY" else SELL
            args = OrderArgs(token_id=token_id, price=price, size=size, side=side_const)
            signed = self.client.create_order(args)
            resp = self.client.post_order(signed)
            if resp and resp.get("success"):
                return {"success": True, "id": resp["orderID"], "resp": resp}
            return {"success": False, "error": (resp or {}).get("errorMsg", "Unknown"), "resp": resp}
        except Exception as e:
            return {"success": False, "error": str(e)[:300], "resp": None}

    def get_price(self, token_id: str) -> float:
        try:
            result = self.client.get_midpoint(token_id)
            if isinstance(result, dict) and 'mid' in result:
                return float(result['mid'])
            return 0.0
        except Exception as e:
            return 0.0

    def cancel_order(self, order_id: str) -> dict:
        try:
            resp = self.client.cancel(order_id)
            return {"success": True, "resp": resp}
        except Exception as e:
            return {"success": False, "error": str(e)[:200]}

    def can_sell(self) -> bool:
        return True

    def get_open_orders(self) -> list:
        try:
            res = self.client.get_orders()
            return res if isinstance(res, list) else []
        except Exception:
            return []

# ===================== WebSocket =====================
class WSMonitor:
    def __init__(self, engine):
        self.engine = engine
        self.url = "wss://ws-subscriptions-clob.polymarket.com/ws/user"
        self.running = True

    async def connect(self):
        while self.running:
            try:
                async with websockets.connect(self.url, proxy="http://127.0.0.1:8118") as ws:
                    log("🔌 WebSocket 连接成功")
                    await ws.send(json.dumps({
                        "type": "user",
                        "auth": {
                            "apiKey": self.engine.client.api_key,
                            "secret": self.engine.client.api_secret,
                            "passphrase": self.engine.client.api_passphrase,
                        }
                    }))
                    async for msg in ws:
                        await self.handle(msg)
            except Exception as e:
                log(f"⚠️ WS 异常: {e}")
                await asyncio.sleep(CONFIG["ws_retry_delay"])

    async def handle(self, msg: str):
        try:
            if msg == "PONG":
                return
            data = json.loads(msg)
            msg_type = data.get("type", "")
            if msg_type == "UPDATE":
                self.engine.on_order_update(data)
            elif msg_type == "PRICE_CHANGE":
                market_id = data.get("market") or data.get("market_id") or data.get("marketId")
                price = float(data.get("price", 0))
                if market_id and price > 0:
                    self.engine._check_price_trigger(market_id, price)
        except Exception as e:
            log(f"⚠️ WS 解析失败: {e}")

# ===================== 引擎 =====================
class Engine:
    def __init__(self):
        self.client = ClobClient()
        self.positions: Dict[str, Position] = {}
        self.processed_buys: Set[str] = set()
        self.processed_sells: Set[str] = set()
        self.placed_markets: Set[str] = set()
        self.stats = Stats()
        self.positions_file = Path(__file__).parent / "state" / "v8_1_positions.json"
        self.positions_file.parent.mkdir(exist_ok=True)
        # ✅ 从文件恢复状态
        self._load_positions()
        self.ws = WSMonitor(self)
        threading.Thread(target=lambda: asyncio.run(self.ws.connect()), daemon=True).start()
        log("🤖 V8.1 启动")
        log(f"策略: 0.3入场 → {CONFIG['tp_price']}止盈 → 两次<{CONFIG['sl_trigger_price']}触发SL@{CONFIG['sl_price']} → 撤掉未成交BUY")
        log(f"📊 已恢复 {len(self.placed_markets)} 个市场，{len(self.positions)} 个持仓")

    def _load_positions(self):
        """从文件恢复持仓状态"""
        try:
            if self.positions_file.exists():
                with open(self.positions_file, "r", encoding="utf-8") as f:
                    data = json.load(f)
                for pos_data in data.get("positions", []):
                    market_id = pos_data["market_id"]
                    # 恢复 placed_markets (防止重复入场)
                    self.placed_markets.add(market_id)
                    # 恢复未关闭的持仓
                    if pos_data.get("state") != PosState.CLOSED:
                        # 尝试获取完整的 Token 信息
                        try:
                            self._restore_position_from_api(market_id, pos_data)
                        except Exception as e:
                            log(f"⚠️ 恢复持仓 {market_id[:20]}... 失败: {e}")
        except Exception as e:
            log(f"⚠️ 恢复持仓失败: {e}")

    def _restore_position_from_api(self, market_id: str, pos_data: dict):
        """从 API 恢复持仓的 Token 信息"""
        import requests
        url = f"https://gamma-api.polymarket.com/markets?id={market_id}"
        resp = requests.get(url, timeout=5)
        if resp.status_code != 200:
            return
        data = resp.json()
        if not data:
            return
        market = data[0]
        clob = market.get("clobTokenIds", "")
        try:
            tokens = json.loads(clob)
        except:
            tokens = [clob]
        tokens = [str(t).strip() for t in tokens if str(t).strip()]
        if len(tokens) < 2:
            return
        # 创建 Position 对象
        pos = Position(
            market_id=market_id,
            market_end_ts=market.get("endDate", int(time.time())),
            yes_token=tokens[0],
            no_token=tokens[1],
            entry_size=CONFIG["entry_size"]
        )
        # 恢复状态
        pos.state = pos_data.get("state", PosState.PENDING)
        pos.yes_buy_order = pos_data.get("yes_buy_order", "")
        pos.no_buy_order = pos_data.get("no_buy_order", "")
        pos.yes_sell_order = pos_data.get("yes_sell_order", "")
        pos.no_sell_order = pos_data.get("no_sell_order", "")
        pos.yes_filled = pos_data.get("yes_filled", False)
        pos.no_filled = pos_data.get("no_filled", False)
        pos.yes_filled_size = pos_data.get("yes_filled_size", 0.0)
        pos.no_filled_size = pos_data.get("no_filled_size", 0.0)
        pos.exit_reason = pos_data.get("exit_reason", "")
        pos.pending_close_pnl = pos_data.get("pending_close_pnl", 0.0)
        pos.sl_trigger_count = pos_data.get("sl_trigger_count", 0)
        pos.last_sl_check_price = pos_data.get("last_sl_check_price", 0.0)
        self.positions[market_id] = pos
        log(f"📂 恢复持仓: {market_id[:20]}... | YES:{pos.yes_filled} NO:{pos.no_filled} | 状态:{pos.state}")

    def dump_positions(self):
        try:
            now = int(time.time())
            payload = {
                "updated_at": datetime.now().isoformat(),
                "timestamp": now,
                "config": {
                    "tp_price": CONFIG["tp_price"],
                    "sl_trigger_price": CONFIG["sl_trigger_price"],
                    "sl_trigger_count": CONFIG["sl_trigger_count"],
                },
                "positions": []
            }
            for pos in self.positions.values():
                payload["positions"].append({
                    "market_id": pos.market_id,
                    "state": pos.state,
                    "open_side": pos.open_side(),
                    "yes_buy_order": pos.yes_buy_order,
                    "no_buy_order": pos.no_buy_order,
                    "yes_sell_order": pos.yes_sell_order,
                    "no_sell_order": pos.no_sell_order,
                    "yes_filled": pos.yes_filled,
                    "no_filled": pos.no_filled,
                    "yes_filled_size": pos.yes_filled_size,
                    "no_filled_size": pos.no_filled_size,
                    "exit_reason": pos.exit_reason,
                    "pending_close_pnl": pos.pending_close_pnl,
                    "sl_trigger_count": pos.sl_trigger_count,
                    "last_sl_check_price": pos.last_sl_check_price,
                })
            with open(self.positions_file, "w", encoding="utf-8") as f:
                json.dump(payload, f, ensure_ascii=False, indent=2)
        except Exception as e:
            log(f"⚠️ 持仓落盘失败: {e}")

    def _mark_closed(self, pos: Position):
        pos.state = PosState.CLOSED
        self.dump_positions()

    def _try_place_tp_sl(self, pos: Position, side: str, order_type: str, retry_count: int = 5) -> bool:
        if not self.client.can_sell():
            return False
        token = pos.yes_token if side == "YES" else pos.no_token
        price = CONFIG["tp_price"] if order_type == "TP" else CONFIG["sl_price"]
        sell_size = pos.yes_filled_size if side == "YES" else pos.no_filled_size
        if sell_size <= 0:
            sell_size = CONFIG["entry_size"]
        
        # WS信号触发，立即挂单；失败后快速短退避重试
        retry_delays = CONFIG.get("tp_sl_retry_delays", [0.2, 0.5, 1.0, 1.5, 2.0])
        max_attempts = min(retry_count, len(retry_delays))
        for attempt in range(max_attempts):
            log(f"📤 [{side}] 尝试挂 {order_type} @{price} (attempt {attempt + 1}/{max_attempts})")
            result = self.client.place_order(token, price, sell_size, "SELL")
            if result["success"]:
                if side == "YES":
                    pos.yes_sell_order = result["id"]
                else:
                    pos.no_sell_order = result["id"]
                if order_type == "TP":
                    pos.state = PosState.TP_PLACED
                    pos.exit_reason = "TP"
                    pos.pending_close_pnl = (CONFIG["tp_price"] - CONFIG["entry_price"]) * sell_size
                    log(f"✅ [{side}] 止盈已挂 @{CONFIG['tp_price']}")
                else:
                    pos.state = PosState.SL_PLACED
                    pos.exit_reason = "SL"
                    pos.pending_close_pnl = (CONFIG["entry_price"] - CONFIG["sl_price"]) * sell_size
                    log(f"🛑 [{side}] 止损已挂 @{CONFIG['sl_price']}")
                self.dump_positions()
                return True
            error_msg = result.get('error', '')
            log(f"❌ [{side}] {order_type} 挂单失败: {error_msg}")
            if attempt < max_attempts - 1:
                delay = retry_delays[attempt]
                log(f"⏳ [{side}] {delay:.1f}秒后重试...")
                time.sleep(delay)
        
        # 5次都失败，发送报警
        log(f"🚨 [{side}] {order_type} 挂单5次全部失败！持仓无保护！")
        send_feishu_notification(
            f"🚨 【V8.1 紧急警告】\n━━━━━━━━━━━━━━━━━━━━\n⚠️ {order_type}挂单5次失败\n📊 市场: {pos.market_id[:20]}...\n💰 持仓: {side} {sell_size} shares\n❌ 错误: {error_msg[:100]}\n━━━━━━━━━━━━━━━━━━━━",
            "warning"
        )
        return False

    def _cancel_order(self, pos: Position, order_id: str, desc: str) -> bool:
        if not order_id:
            return True
        result = self.client.cancel_order(order_id)
        if result["success"]:
            log(f"🚫 撤单成功: {desc}")
            if pos.yes_sell_order == order_id:
                pos.yes_sell_order = ""
            if pos.no_sell_order == order_id:
                pos.no_sell_order = ""
            return True
        log(f"⚠️ 撤单失败: {desc}")
        return False

    def _extract_order_fields(self, order: dict) -> tuple[str, str, str]:
        order_id = str(order.get("id") or order.get("orderID") or order.get("order_id") or "")
        asset_id = str(order.get("asset_id") or order.get("assetId") or order.get("token_id") or order.get("tokenId") or "")
        side = str(order.get("side") or order.get("order_side") or "").upper()
        return order_id, asset_id, side

    def _aggressive_cancel_buy_cleanup(self, pos: Position, side: str, token_id: str, known_order_id: str = "") -> bool:
        quiet_rounds = 0
        cancelled_any = False
        for round_no in range(1, CONFIG["aggressive_cancel_rounds"] + 1):
            found_this_round = False

            if known_order_id:
                result = self.client.cancel_order(known_order_id)
                if result["success"]:
                    log(f"✅ [{side}] BUY 撤单成功 | source=local | round={round_no}")
                    cancelled_any = True
                    found_this_round = True
                    if side == "YES":
                        pos.yes_buy_order = ""
                    else:
                        pos.no_buy_order = ""
                    known_order_id = ""
                    self.dump_positions()
                else:
                    log(f"⚠️ [{side}] 本地 BUY 撤单失败 | round={round_no} | err={result.get('error')}")

            try:
                open_orders = self.client.get_open_orders()
            except Exception as e:
                open_orders = []
                log(f"⚠️ [{side}] 查询 open orders 失败 | round={round_no} | err={e}")

            matched_orders = []
            for order in open_orders:
                order_id, asset_id, order_side = self._extract_order_fields(order)
                if asset_id == str(token_id) and order_side == "BUY" and order_id:
                    matched_orders.append(order_id)

            if matched_orders:
                found_this_round = True
                for order_id in matched_orders:
                    result = self.client.cancel_order(order_id)
                    if result["success"]:
                        log(f"✅ [{side}] BUY 撤单成功 | source=open_orders | round={round_no} | order={order_id[:12]}")
                        cancelled_any = True
                        if side == "YES" and pos.yes_buy_order == order_id:
                            pos.yes_buy_order = ""
                        if side == "NO" and pos.no_buy_order == order_id:
                            pos.no_buy_order = ""
                        self.dump_positions()
                    else:
                        log(f"⚠️ [{side}] open_orders BUY 撤单失败 | round={round_no} | order={order_id[:12]} | err={result.get('error')}")

            if found_this_round:
                quiet_rounds = 0
            else:
                quiet_rounds += 1
                log(f"ℹ️ [{side}] 本轮未发现残留 BUY | round={round_no} | quiet={quiet_rounds}/{CONFIG['aggressive_cancel_quiet_rounds']}")
                if quiet_rounds >= CONFIG["aggressive_cancel_quiet_rounds"]:
                    log(f"✅ [{side}] 连发撤 BUY 清场结束")
                    return True

            if round_no < CONFIG["aggressive_cancel_rounds"]:
                time.sleep(CONFIG["aggressive_cancel_interval"])

        if cancelled_any:
            log(f"✅ [{side}] 连发撤 BUY 达到最大轮数后结束")
            return True
        log(f"⚠️ [{side}] 连发撤 BUY 结束：未确认发现残留挂单")
        return False

    def _force_cancel_other_buy(self, pos: Position, filled_side: str) -> bool:
        """✅ TP/SL 成交后强制撤销另一边 BUY 挂单（短时连发清场）"""
        other_side = "NO" if filled_side == "YES" else "YES"
        other_order = pos.no_buy_order if filled_side == "YES" else pos.yes_buy_order
        token = pos.no_token if filled_side == "YES" else pos.yes_token
        log(f"⚡ [{other_side}] TP/SL 成交，启动连发撤 BUY 清场")
        return self._aggressive_cancel_buy_cleanup(pos, other_side, token, other_order)

    def _sweep_post_exit_buy_cleanup(self):
        """周期性兜底：已退出/SL挂单中的仓位继续补扫残留 BUY，避免遗漏到市场结束"""
        now_ts = time.time()
        for pos in list(self.positions.values()):
            try:
                if pos.state != PosState.CLOSED:
                    continue
                if pos.exit_reason not in {"SL", "TP"}:
                    continue
                last_cleanup_ts = getattr(pos, "last_cleanup_ts", 0.0) or 0.0
                if now_ts - last_cleanup_ts < CONFIG["poll_price_interval"]:
                    continue
                open_side = pos.open_side()
                if open_side == "YES":
                    other_side = "NO"
                    other_order = pos.no_buy_order
                    token = pos.no_token
                else:
                    other_side = "YES"
                    other_order = pos.yes_buy_order
                    token = pos.yes_token
                if not token:
                    continue
                log(f"🩺 [{other_side}] 周期性兜底扫描残留 BUY | market={pos.market_id[:20]}")
                self._aggressive_cancel_buy_cleanup(pos, other_side, token, other_order)
                pos.last_cleanup_ts = now_ts
                self.dump_positions()
            except Exception as e:
                log(f"⚠️ [BUY-SWEEP] 兜底扫描失败 {pos.market_id[:20]}...: {e}")

    def _protect_position_after_fill(self, pos: Position, side: str):
        fill_size = pos.yes_filled_size if side == "YES" else pos.no_filled_size
        log(f"💥 [{side}] 买入成交")
        if pos.has_both_filled():
            log("💰 双边套利成立")
            if pos.yes_sell_order:
                self._cancel_order(pos, pos.yes_sell_order, "YES 保护单")
            if pos.no_sell_order:
                self._cancel_order(pos, pos.no_sell_order, "NO 保护单")
            pos.state = PosState.HEDGED
            profit = (1 - 2 * CONFIG["entry_price"]) * CONFIG["entry_size"]
            self.stats.scene2_count += 1
            self.stats.scene2_profit += profit
            log(f"💰 场景2完成! 利润: ${profit:.2f}")
            log_report(self.stats.report())
            # 通知：双边套利
            msg = NotificationFormatter.format_arbitrage(
                pos.market_id, profit, self.stats.scene2_count
            )
            send_feishu_notification(msg, "success")
            self._mark_closed(pos)
            return
        if pos.is_single_exposure():
            if fill_size and fill_size < CONFIG["min_protect_size"]:
                log(f"⚠️ [{side}] 成交数量过小({fill_size})，低于最小保护挂单量 {CONFIG['min_protect_size']}，暂不挂 TP/SL")
                self.dump_positions()
                return
            if pos.state in {PosState.TP_PLACED, PosState.SL_PLACED, PosState.HEDGED}:
                log(f"ℹ️ [{side}] 已有保护状态 {pos.state}，跳过重复挂保护单")
                return
            log(f"🎯 [{side}] 单边暴露，挂 TP @{CONFIG['tp_price']}")
            # 方案1：只挂 TP；SL 改为价格触发后再执行
            if self._try_place_tp_sl(pos, side, "TP"):
                pos.state = PosState.TP_PLACED
                pos.exit_reason = "TP"
                pos.sl_trigger_count = 0
                pos.last_sl_check_price = 0.0
                self.dump_positions()
                msg = NotificationFormatter.format_buy_filled(
                    pos.market_id, side, CONFIG['entry_price'], fill_size or CONFIG['entry_size']
                )
                send_feishu_notification(msg, "info")
                log(f"✅ [{side}] 已进入 TP 保护，等待两次<{CONFIG['sl_trigger_price']} 触发 SL")
            else:
                self.dump_positions()
                msg = NotificationFormatter.format_buy_filled(
                    pos.market_id, side, CONFIG['entry_price'], fill_size or CONFIG['entry_size']
                )
                send_feishu_notification(msg, "info")
                log(f"🚨 [{side}] TP挂单失败，持仓无保护！")

    def on_buy_fill(self, token_id: str, order_id: str, size: float = 0.0):
        if order_id and order_id in self.processed_buys:
            return
        if order_id:
            self.processed_buys.add(order_id)
        for pos in self.positions.values():
            if pos.state == PosState.CLOSED:
                continue
            is_yes = token_id == pos.yes_token
            is_no = token_id == pos.no_token
            if not is_yes and not is_no:
                continue
            side = "YES" if is_yes else "NO"
            if is_yes and pos.yes_filled:
                return
            if is_no and pos.no_filled:
                return
            if is_yes:
                pos.yes_filled = True
                pos.yes_filled_size = size or CONFIG["entry_size"]
            else:
                pos.no_filled = True
                pos.no_filled_size = size or CONFIG["entry_size"]
            self._protect_position_after_fill(pos, side)
            return

    def on_sell_fill(self, token_id: str, order_id: str):
        if order_id and order_id in self.processed_sells:
            return
        if order_id:
            self.processed_sells.add(order_id)
        for pos in self.positions.values():
            if pos.state == PosState.CLOSED:
                continue
            is_yes = token_id == pos.yes_token
            is_no = token_id == pos.no_token
            if not is_yes and not is_no:
                continue
            side = "YES" if is_yes else "NO"
            if pos.state not in {PosState.TP_PLACED, PosState.SL_PLACED, PosState.HEDGED}:
                continue
            log(f"💵 [{side}] 卖出成交 | {pos.exit_reason}")
            if pos.exit_reason == "TP":
                self.stats.scene1_count += 1
                self.stats.scene1_profit += pos.pending_close_pnl
                log(f"🎯 止盈完成! 利润: ${pos.pending_close_pnl:.2f}")
                # 通知：止盈成交
                msg = NotificationFormatter.format_tp_filled(
                    pos.market_id, side, CONFIG['tp_price'], 
                    pos.pending_close_pnl, self.stats.scene1_count
                )
                send_feishu_notification(msg, "success")
            elif pos.exit_reason == "SL":
                self.stats.scene3_count += 1
                self.stats.scene3_loss += pos.pending_close_pnl
                log(f"🛑 止损完成! 亏损: ${pos.pending_close_pnl:.2f}")
                # 通知：止损成交
                msg = NotificationFormatter.format_sl_filled(
                    pos.market_id, side, CONFIG['sl_price'], 
                    pos.pending_close_pnl, self.stats.scene3_count
                )
                send_feishu_notification(msg, "warning")
            log_report(self.stats.report())
            # ✅ 强制撤销另一边 BUY
            self._force_cancel_other_buy(pos, side)
            self._mark_closed(pos)
            return

    def on_order_update(self, data: dict):
        order_id = data.get("id") or data.get("orderID") or ""
        status = str(data.get("status", "")).upper()
        event_type = str(data.get("event_type", "")).upper()
        asset_id = str(data.get("asset_id") or data.get("assetId") or "")
        side = str(data.get("side", "")).upper()
        size_matched = data.get("size_matched") or data.get("matched_size")
        if not order_id:
            return
        filled_like = {"MATCHED", "FILLED"}
        try:
            matched_num = float(size_matched or 0)
        except:
            matched_num = 0.0
        if status not in filled_like and event_type not in filled_like and matched_num <= 0:
            return
        if side == "BUY" and matched_num > 0 and asset_id:
            for pos in self.positions.values():
                if pos.state == PosState.CLOSED:
                    continue
                if asset_id == str(pos.yes_token):
                    pos.yes_filled = True
                    pos.yes_filled_size = matched_num
                    self._protect_position_after_fill(pos, "YES")
                    return
                if asset_id == str(pos.no_token):
                    pos.no_filled = True
                    pos.no_filled_size = matched_num
                    self._protect_position_after_fill(pos, "NO")
                    return
        for pos in self.positions.values():
            if pos.state == PosState.CLOSED:
                continue
            if side == "SELL":
                if order_id == pos.yes_sell_order or asset_id == str(pos.yes_token):
                    self.on_sell_fill(pos.yes_token, order_id)
                    return
                if order_id == pos.no_sell_order or asset_id == str(pos.no_token):
                    self.on_sell_fill(pos.no_token, order_id)
                    return

    def _check_price_trigger(self, market_id: str, price: float):
        """✅ 连续两次检查低于触发价后挂 SL（只在 TP 挂上后才执行）"""
        for pos in self.positions.values():
            if pos.state == PosState.CLOSED:
                continue
            if pos.market_id != market_id:
                continue
            if pos.state != PosState.TP_PLACED:
                continue
            side = pos.open_side()
            if not side:
                continue
            fill_size = pos.yes_filled_size if side == "YES" else pos.no_filled_size
            if fill_size and fill_size < CONFIG["min_protect_size"]:
                continue
            trigger_price = CONFIG["sl_trigger_price"]
            if price < trigger_price:
                pos.sl_trigger_count += 1
                log(f"📉 [SL-TRIGGER] {side} 价格 {price} < {trigger_price} | count={pos.sl_trigger_count}/{CONFIG['sl_trigger_count']}")
                msg = NotificationFormatter.format_sl_trigger(
                    pos.market_id, side, price, trigger_price, pos.sl_trigger_count
                )
                send_feishu_notification(msg, "warning")
                self.dump_positions()
                if pos.sl_trigger_count >= CONFIG["sl_trigger_count"]:
                    log(f"🚨 [SL-TRIGGER] {side} 触发次数达标，启动挂 SL 流程")
                    self._trigger_sl(pos, side)
            else:
                if pos.sl_trigger_count > 0:
                    log(f"📈 [SL-TRIGGER] {side} 价格回升至 {price}，重置触发计数")
                    pos.sl_trigger_count = 0
                    self.dump_positions()
            pos.last_sl_check_price = price

    def _trigger_sl(self, pos: Position, side: str):
        """启动止损流程：先撤 TP，再挂 SL；对侧 BUY 在 SL 成交后清理"""
        if pos.state == PosState.SL_PLACED:
            log(f"ℹ️ [{side}] SL 已在挂单中，跳过重复触发")
            return
        current_sell = pos.yes_sell_order if side == "YES" else pos.no_sell_order
        if current_sell:
            log(f"🧹 撤 TP | {side}")
            cancelled = self._cancel_order(pos, current_sell, f"{side} TP")
            if not cancelled:
                log(f"⚠️ [{side}] 撤 TP 失败，放弃本次 SL 挂单")
                return
        pos.state = PosState.PENDING
        self.dump_positions()
        log(f"🛑 挂 SL | {side} @{CONFIG['sl_price']}")
        if self._try_place_tp_sl(pos, side, "SL"):
            pos.state = PosState.SL_PLACED
            self.dump_positions()
        else:
            log(f"🚨 [{side}] SL 挂单失败，尝试恢复 TP 保护")
            if self._try_place_tp_sl(pos, side, "TP"):
                pos.state = PosState.TP_PLACED
                pos.exit_reason = "TP"
                self.dump_positions()

    def _poll_price_triggers(self):
        """轮询兜底：检查 TP 保护中的持仓价格，避免 WS 漏触发"""
        now_ts = time.time()
        for pos in list(self.positions.values()):
            try:
                if pos.state != PosState.TP_PLACED:
                    continue
                if now_ts - pos.last_poll_ts < CONFIG["poll_price_interval"]:
                    continue
                side = pos.open_side()
                if not side:
                    continue
                token = pos.yes_token if side == "YES" else pos.no_token
                price = self.client.get_price(token)
                pos.last_poll_ts = now_ts
                if price and price > 0:
                    log(f"🔍 [POLL] {side} 当前价格 {price:.4f} | market={pos.market_id}")
                    self._check_price_trigger(pos.market_id, price)
            except Exception as e:
                log(f"⚠️ [POLL] 价格轮询失败 {pos.market_id[:20]}...: {e}")

    def _place_dual_entry_orders(self, pos: Position) -> bool:
        """严格双边：任一边失败则撤销成功边，并整组重挂"""
        for attempt in range(1, CONFIG["entry_retry_count"] + 1):
            pos.yes_buy_order = ""
            pos.no_buy_order = ""
            log(f"🔁 [{pos.market_id[:20]}] 尝试双边入场 (attempt {attempt}/{CONFIG['entry_retry_count']})")

            r1 = self.client.place_order(pos.yes_token, CONFIG["entry_price"], CONFIG["entry_size"], "BUY")
            if r1["success"]:
                pos.yes_buy_order = r1["id"]
                log("✅ YES 买单已挂")
            else:
                log(f"🚨 YES 买单失败: {r1.get('error', 'Unknown')} | resp: {r1.get('resp')}")

            r2 = self.client.place_order(pos.no_token, CONFIG["entry_price"], CONFIG["entry_size"], "BUY")
            if r2["success"]:
                pos.no_buy_order = r2["id"]
                log("✅ NO 买单已挂")
            else:
                log(f"🚨 NO 买单失败: {r2.get('error', 'Unknown')} | resp: {r2.get('resp')}")

            if pos.yes_buy_order and pos.no_buy_order:
                return True

            log(f"🚨 [{pos.market_id[:20]}] 一边失败，撤销已成功边后整组重挂")
            if pos.yes_buy_order:
                self._cancel_order(pos, pos.yes_buy_order, "YES BUY 回滚")
                pos.yes_buy_order = ""
            if pos.no_buy_order:
                self._cancel_order(pos, pos.no_buy_order, "NO BUY 回滚")
                pos.no_buy_order = ""

            if attempt < CONFIG["entry_retry_count"]:
                time.sleep(CONFIG["entry_retry_delay"])

        log(f"❌ [{pos.market_id[:20]}] 双边入场最终失败，放弃本轮")
        return False

    def scan_and_enter(self):
        """扫描入场"""
        now = int(time.time())
        period = 300
        next_market = ((now // period) * period) + period
        try:
            url = f"https://gamma-api.polymarket.com/markets?slug=btc-updown-5m-{next_market}"
            resp = requests.get(url, timeout=5)
            if resp.status_code != 200:
                return
            data = resp.json()
            if not data:
                return
            market = data[0]
            mid = market.get("id")
            if not mid or mid in self.placed_markets:
                return
            clob = market.get("clobTokenIds", "")
            try:
                tokens = json.loads(clob)
            except:
                tokens = [clob]
            tokens = [str(t).strip() for t in tokens if str(t).strip()]
            if len(tokens) < 2:
                return
            self.placed_markets.add(mid)
            pos = Position(
                market_id=mid,
                market_end_ts=next_market,
                yes_token=tokens[0],
                no_token=tokens[1],
                entry_size=CONFIG["entry_size"]
            )
            log(f"🎯 入场: {mid[:20]}... | TP={CONFIG['tp_price']}, SL触发<{CONFIG['sl_trigger_price']}x{CONFIG['sl_trigger_count']}次")
            # 通知：入场
            msg = NotificationFormatter.format_entry(mid, "YES/NO", CONFIG['entry_price'], CONFIG['entry_size'])
            send_feishu_notification(msg, "info")
            if self._place_dual_entry_orders(pos):
                self.positions[mid] = pos
                self.dump_positions()
            else:
                log(f"🚫 [{mid[:20]}] 本轮放弃：双边整组重挂后仍失败")
        except Exception as e:
            log(f"⚠️ 扫描入场失败: {e}")

    def run(self):
        time.sleep(3)
        # 启动通知
        send_feishu_notification(
            f"🚀 【V8.1 启动】\n━━━━━━━━━━━━━━━━━━━━\n⏰ 启动时间: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n📊 策略: 0.3入场 → {CONFIG['tp_price']}止盈 → 两次<{CONFIG['sl_trigger_price']}触发SL\n💰 单量: {CONFIG['entry_size']} shares\n━━━━━━━━━━━━━━━━━━━━",
            "info"
        )
        while True:
            try:
                self.scan_and_enter()
                self._poll_price_triggers()
                self._sweep_post_exit_buy_cleanup()
                self.dump_positions()
                if time.time() - self.stats.last_report >= 300:
                    report = self.stats.report()
                    log_report(report)
                    # 发送定期报告通知
                    msg = NotificationFormatter.format_daily_report(self.stats)
                    send_feishu_notification(msg, "info")
                    self.stats.last_report = time.time()
                time.sleep(CONFIG["loop_interval"])
            except Exception as e:
                log(f"⚠️ 主循环异常: {e}")
                time.sleep(5)

if __name__ == "__main__":
    Engine().run()
