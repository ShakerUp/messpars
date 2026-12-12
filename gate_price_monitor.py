"""Public Gate USDT perpetual mark/last-price monitor."""

import asyncio
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from html import escape
import logging
import json
import re
import time

from stock_calendar import get_json, load_state, save_state

STATE_FILE = "gate_price_monitor_state.json"
BASE_URL = "https://api.gateio.ws/api/v4/futures/usdt"
WS_URL = "wss://fx-ws.gateio.ws/v4/ws/usdt"
COOLDOWN_SECONDS = 15 * 60
MIN_ALERT_SECONDS = 3
GROWTH_POINTS = Decimal("10")
SNAPSHOT_INTERVAL_SECONDS = 15
HEALTH = {}
POSITION_LIMITS = {}
logger = logging.getLogger(__name__)
RWA_TYPES = {"stocks": "акции", "metals": "металлы", "indices": "индексы",
             "forex": "валюты", "commodities": "сырьё", "rwa": "RWA"}


def number(value):
    try:
        result = Decimal(str(value))
        return result if result.is_finite() and result > 0 else None
    except InvalidOperation:
        return None


def normalize_contract(value):
    value = value.strip().upper()
    if value.endswith("_USDT"):
        base = value[:-5]
    elif value.endswith("USDT"):
        base = value[:-4]
    else:
        base = value
    if not re.fullmatch(r"[A-Z0-9][A-Z0-9._-]{0,39}", base):
        raise ValueError("Некорректный тикер")
    return base + "_USDT"


def parse_blacklist(text):
    return sorted({normalize_contract(v) for v in re.split(r"[,\s]+", text.strip()) if v}) if text.strip() != "0" else []


def is_active_contract(contract):
    return contract.get("status", "trading") in {"trading", "delisting"}


def signals(tickers, contracts, threshold, blacklist):
    result = []
    for ticker in tickers:
        name = ticker.get("contract", "")
        contract = contracts.get(name)
        if not contract or name in blacklist or not re.fullmatch(r"[A-Z0-9._-]+_USDT", name):
            continue
        if not is_active_contract(contract):
            continue
        last, mark = number(ticker.get("last")), number(ticker.get("mark_price"))
        if last is None or mark is None:
            continue
        deviation = (last / mark - 1) * 100
        result.append({"contract": name, "last": last, "mark": mark, "deviation": deviation,
                       "triggered": abs(deviation) >= threshold, "metadata": contract})
    return sorted(result, key=lambda s: abs(s["deviation"]), reverse=True)


def should_alert(signal, previous, now):
    if not signal["triggered"]:
        return False
    if not previous:
        return True
    elapsed = now - previous.get("sent_at", 0)
    if elapsed < MIN_ALERT_SECONDS:
        return False
    if previous.get("active") is False:
        return True
    previous_deviation = number(previous.get("deviation"))
    increased = previous_deviation is not None and abs(signal["deviation"]) >= previous_deviation + GROWTH_POINTS
    return (increased or previous.get("direction") != (1 if signal["deviation"] > 0 else -1)
            or elapsed >= COOLDOWN_SECONDS)


def limit_for_leverage(tiers, leverage):
    leverage = number(leverage)
    if leverage is None or not isinstance(tiers, list):
        return None
    eligible = []
    for tier in tiers:
        maximum, limit = number(tier.get("leverage_max")), number(tier.get("risk_limit"))
        if maximum is not None and limit is not None and maximum >= leverage:
            eligible.append(limit)
    return max(eligible) if eligible else None


async def fetch_position_limit(signal):
    metadata = signal["metadata"]
    key = (signal["contract"], str(metadata.get("leverage_max")), str(metadata.get("config_change_time")))
    cached = POSITION_LIMITS.get(key)
    if cached and cached[0] > time.monotonic():
        return cached[1]
    try:
        tiers = await asyncio.to_thread(get_json, BASE_URL + "/risk_limit_tiers", {"contract": signal["contract"]})
        limit = limit_for_leverage(tiers, metadata.get("leverage_max"))
        POSITION_LIMITS[key] = (time.monotonic() + (900 if limit is not None else 60), limit)
        return limit
    except Exception as exc:
        logger.warning("[GATE POSITION LIMIT] %s: %s", signal["contract"], exc)
        POSITION_LIMITS[key] = (time.monotonic() + 60, None)
        return None


def alert_text(signal, detected_at):
    metadata = signal["metadata"]
    category = metadata.get("contract_type")
    kind = "RWA · " + RWA_TYPES[category] if category in RWA_TYPES else (
        "Крипта" if category in {"", "crypto"} else "Тип не определён")
    if metadata.get("is_pre_market"):
        kind += " · премаркет"
    leverage, limit = number(metadata.get("leverage_max")), number(metadata.get("position_limit"))
    leverage_text = f"{leverage:g}x" if leverage else "нет данных"
    limit_text = f"{limit:,.0f} $".replace(",", " ") if limit else "нет данных"
    status_text = "\n⚠️ Контракт в процессе делистинга" if metadata.get("in_delisting") or metadata.get("status") == "delisting" else ""
    name = signal["contract"]
    return (
        f'<b>{signal["deviation"]:+.2f}% · '
        f'<a href="https://www.gate.com/futures/USDT/{escape(name, quote=True)}">{escape(name.replace("_USDT", "USDT"))}</a> · {kind}</b>\n\n'
        f'Цена: <b>{signal["last"]:f}</b>\n'
        f'Справедливая: <b>{signal["mark"]:f}</b>\n\n'
        f'Макс. позиция ({leverage_text}): {limit_text}{status_text}\n\n'
        f'Обнаружено: {detected_at} (Киев)'
    )


class AlertBook:
    def __init__(self, state):
        self.state = state
        self.latest = {}
        self.episodes = {}
        self.settings = {}
        self.contracts = {}
        self.threshold = None
        self.dirty = False

    def configure(self, settings):
        threshold = number(settings.get("gate_price_threshold_pct"))
        config = [settings.get("gate_price_target_chat_id"), settings.get("gate_price_target_topic_id"), str(threshold)]
        if config != self.state.get("config"):
            self.state = {"config": config, "alerts": {}}
            self.latest.clear()
            self.dirty = True
        self.settings, self.threshold = settings, threshold
        blocked = set(settings.get("gate_price_blacklist", []))
        for name in blocked:
            self.latest.pop(name, None)
            if name in self.state.setdefault("alerts", {}):
                del self.state["alerts"][name]
                self.dirty = True

    @property
    def enabled(self):
        return self.settings.get("gate_price_enabled") and self.settings.get("gate_price_target_chat_id") is not None and self.threshold is not None

    def update(self, found, now):
        for signal in found:
            name = signal["contract"]
            old = self.latest.get(name)
            if not signal["triggered"]:
                if old and old["triggered"]:
                    self.episodes[name] = self.episodes.get(name, 0) + 1
                previous = self.state.setdefault("alerts", {}).get(name)
                if previous and previous.get("active") is not False:
                    previous["active"] = False
                    self.dirty = True
            # Coalesce ticks: there is only one latest value per contract, no alert queue.
            self.latest[name] = {**signal, "received_at": now}

    def candidates(self, now):
        return sorted((s for s in self.latest.values() if now - s["received_at"] < 30
                       and should_alert(s, self.state.setdefault("alerts", {}).get(s["contract"]), now)),
                      key=lambda s: abs(s["deviation"]), reverse=True)

    def acknowledge(self, signal, episode, now):
        name = signal["contract"]
        current = self.latest.get(name)
        self.state.setdefault("alerts", {})[name] = {
            "sent_at": now, "direction": 1 if signal["deviation"] > 0 else -1,
            "deviation": str(abs(signal["deviation"])),
            "active": bool(current and current["triggered"] and self.episodes.get(name, 0) == episode),
        }
        self.dirty = True


async def receive_prices(book):
    failures = 0
    while True:
        try:
            if not book.enabled:
                HEALTH["status"] = "Монитор выключен"
                await asyncio.sleep(0.5)
                continue
            from websockets.asyncio.client import connect
            HEALTH["status"] = "Загрузка контрактов"
            rows = await asyncio.to_thread(get_json, BASE_URL + "/contracts")
            if not isinstance(rows, list) or not rows:
                raise ValueError("Gate contracts unavailable")
            contracts = {r["name"]: r for r in rows if is_active_contract(r)}
            if not contracts:
                raise ValueError("Gate returned no active contracts")
            book.contracts = contracts
            HEALTH["status"] = "Подключение WebSocket"
            async with connect(WS_URL, ping_interval=20, ping_timeout=20, max_size=8 * 1024 * 1024) as ws:
                names = sorted(contracts)
                for start in range(0, len(names), 100):
                    await ws.send(json.dumps({"time": int(time.time()), "channel": "futures.tickers",
                                              "event": "subscribe", "payload": names[start:start + 100]}))
                logger.info("[GATE PRICE WS] Подписка: %s контрактов", len(names))
                HEALTH.update(status="Подписка отправлена, ожидание котировок", subscribed=len(names))
                quotes = {}
                connected_at = time.monotonic()
                while book.enabled and time.monotonic() - connected_at < 900:
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=1)
                    except asyncio.TimeoutError:
                        continue
                    message = json.loads(raw)
                    if message.get("error"):
                        raise ValueError(str(message["error"]))
                    if message.get("channel") != "futures.tickers" or message.get("event") != "update":
                        continue
                    result = message.get("result", [])
                    result = [result] if isinstance(result, dict) else result
                    updated = []
                    for row in result:
                        name = row.get("contract")
                        if name not in contracts:
                            continue
                        previous = quotes.get(name, {})
                        if row.get("t", 0) < previous.get("t", 0):
                            continue
                        quotes[name] = {**previous, **row}
                        updated.append(quotes[name])
                    book.update(signals(updated, contracts, book.threshold, set(book.settings.get("gate_price_blacklist", []))), time.time())
                    HEALTH.update(last_scan=datetime.now(timezone.utc).isoformat(), checked=len(quotes), error=None, status="WebSocket получает котировки")
                    failures = 0
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            failures += 1
            HEALTH["error"] = str(exc)[:180]
            HEALTH["status"] = "Переподключение WebSocket"
            logger.exception("[GATE PRICE WS] Переподключение")
            book.latest.clear()
            await asyncio.sleep(min(60, 2 ** min(failures, 5)))
        finally:
            book.latest.clear()


def apply_snapshot(book, tickers, started_at, received_at):
    if not book.enabled:
        return 0
    found = signals(tickers, book.contracts, book.threshold, set(book.settings.get("gate_price_blacklist", [])))
    silent = []
    for signal in found:
        previous = book.latest.get(signal["contract"])
        # An HTTP response must never overwrite ticks received while it was in flight.
        if previous and started_at - previous["received_at"] < SNAPSHOT_INTERVAL_SECONDS:
            continue
        silent.append(signal)
    book.update(silent, received_at)
    return len(silent)


async def receive_snapshots(book):
    while True:
        try:
            if not book.enabled or not book.contracts:
                await asyncio.sleep(0.5)
                continue
            started_at = time.time()
            tickers = await asyncio.to_thread(get_json, BASE_URL + "/tickers")
            if not isinstance(tickers, list) or not tickers:
                raise ValueError("Gate ticker snapshot unavailable")
            count = apply_snapshot(book, tickers, started_at, time.time())
            HEALTH.update(snapshot_at=datetime.now(timezone.utc).isoformat(), snapshot_count=count)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("[GATE PRICE SNAPSHOT] %s", exc)
        await asyncio.sleep(SNAPSHOT_INTERVAL_SECONDS)


async def dispatch_alerts(book, send, kyiv_zone):
    if not book.enabled:
        return
    for signal in book.candidates(time.time())[:10]:
        name = signal["contract"]
        # An earlier Telegram send may have yielded while newer ticks arrived.
        current = book.latest.get(name)
        if current is not signal or not should_alert(signal, book.state["alerts"].get(name), time.time()):
            continue
        config = book.state.get("config")
        limit = await fetch_position_limit(signal)
        current = book.latest.get(name)
        if (not book.enabled or book.state.get("config") != config or current is None
                or time.time() - current["received_at"] >= 30
                or not should_alert(current, book.state["alerts"].get(name), time.time())):
            continue
        if current["metadata"].get("leverage_max") != signal["metadata"].get("leverage_max"):
            continue
        signal = current
        enriched = {**signal, "metadata": {**signal["metadata"], "position_limit": limit}}
        episode = book.episodes.get(name, 0)
        config = book.state.get("config")
        await send(book.settings, alert_text(enriched, datetime.now(kyiv_zone).strftime("%d.%m %H:%M:%S")))
        if book.state.get("config") == config:
            book.acknowledge(signal, episode, time.time())
            save_state(book.state, STATE_FILE)
            book.dirty = False
        logger.info("[GATE PRICE ALERT] %s deviation=%s%%", name, signal["deviation"])


async def monitor(load_settings, send, kyiv_zone):
    book = AlertBook(load_state(STATE_FILE))
    book.configure(load_settings())
    receiver = asyncio.create_task(receive_prices(book))
    snapshots = asyncio.create_task(receive_snapshots(book))
    try:
        while True:
            try:
                book.configure(load_settings())
                await dispatch_alerts(book, send, kyiv_zone)
                if book.dirty:
                    save_state(book.state, STATE_FILE)
                    book.dirty = False
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                HEALTH["error"] = str(exc)[:180]
                logger.exception("[GATE PRICE SEND] Ошибка отправки")
                await asyncio.sleep(3)
            await asyncio.sleep(0.1)
    finally:
        receiver.cancel()
        snapshots.cancel()
        await asyncio.gather(receiver, snapshots, return_exceptions=True)
