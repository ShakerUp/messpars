"""Watch the same public dividend and earnings feeds used by Binance Stocks."""

import asyncio
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation
from html import escape
import json
import logging
import time

from stock_calendar import get_json, load_state, save_state

STATE_FILE = "binance_stock_calendar_state.json"
POLL_SECONDS = 60
PAGE_URL = "https://www.binance.com/en/stocks/calendar"
PATHS = {
    "dividends": "/bapi/equity/v1/public/equity/corporate-actions/dividends/by-date-range",
    "earnings": "/bapi/equity/v1/public/equity/earnings/by-date-range",
}
FIELDS = {
    "dividends": ("exDividendDate", "paymentDate", "dividendAmount", "currency", "recordDate",
                  "declarationDate", "frequency", "distributionType", "splitAdjustedAmount"),
    "earnings": ("date", "time", "dateStatus", "fiscalYear", "fiscalPeriod", "currency",
                 "estimatedEps", "actualEps", "estimatedRevenue", "actualRevenue"),
}
NUMBERS = {"dividendAmount", "splitAdjustedAmount", "estimatedEps", "actualEps", "estimatedRevenue", "actualRevenue"}
HEALTH = {}
logger = logging.getLogger(__name__)


def event_date(row):
    return row.get("exDividendDate") or row.get("date")


def parse_events(payload, kind):
    if not isinstance(payload, dict) or payload.get("code") != "000000" or not isinstance(payload.get("data"), list):
        raise ValueError(f"Binance {kind}: invalid calendar response")
    rows = []
    for raw in payload["data"]:
        if not isinstance(raw, dict) or not raw.get("symbol"):
            raise ValueError("Binance calendar row has no symbol")
        row = {field: raw.get(field) for field in FIELDS[kind]}
        row.update(symbol=raw["symbol"], assetCode=raw.get("assetCode") or raw["symbol"], kind=kind)
        datetime.strptime(str(event_date(row)), "%Y-%m-%d")
        for field in NUMBERS & row.keys():
            if row[field] is not None:
                try:
                    number = Decimal(str(row[field]))
                    if not number.is_finite():
                        raise ValueError("Non-finite calendar value")
                    row[field] = format(number.normalize(), "f")
                except InvalidOperation as exc:
                    raise ValueError("Invalid calendar amount") from exc
        rows.append(row)
    return rows


def fetch_calendar(today, get=get_json):
    start, end = today - timedelta(days=7), today + timedelta(days=90)
    requests = []
    day = start
    while day <= end:
        stop = min(day + timedelta(days=6), end)
        for kind in PATHS:
            requests.append((kind, day.isoformat(), stop.isoformat()))
        day = stop + timedelta(days=1)

    def fetch(request):
        kind, first, last = request
        payload = get("https://www.binance.com" + PATHS[kind],
                      {"startDate": first, "endDate": last, "market": "US"})
        return parse_events(payload, kind)

    groups = defaultdict(list)
    # Seven-day ranges match the UI and avoid Binance's maximum date-span limit.
    with ThreadPoolExecutor(max_workers=4) as pool:
        for rows in pool.map(fetch, requests):
            for row in rows:
                if start.isoformat() <= event_date(row) <= end.isoformat():
                    groups[row["kind"] + ":" + row["assetCode"]].append(row)
    groups = {key: sorted(rows, key=lambda row: (event_date(row), json.dumps(row, sort_keys=True))) for key, rows in groups.items()}
    return {"start": start.isoformat(), "end": end.isoformat(), "groups": groups}


def changes(previous, snapshot, blacklist=()):
    old_groups = previous.get("groups", {})
    new_groups = snapshot["groups"]
    for key in sorted(old_groups.keys() | new_groups.keys()):
        old = [row for row in old_groups.get(key, []) if snapshot["start"] <= event_date(row) <= snapshot["end"]]
        new = new_groups.get(key, [])
        if old == new:
            continue
        row = (new or old)[0]
        if row["symbol"] in blacklist:
            continue
        yield key, old, new


def describe(row):
    if row["kind"] == "dividends":
        text = f"Экс: {row['exDividendDate']} · {row.get('dividendAmount') or '—'} {row.get('currency') or ''}"
        text += f" · выплата: {row.get('paymentDate') or 'не указана'}"
        for field, label in (("recordDate", "реестр"), ("declarationDate", "объявлено"), ("distributionType", "тип")):
            if row.get(field) is not None:
                text += f" · {label}: {row[field]}"
    else:
        text = f"{row['date']} {row.get('time') or ''} (время календаря) · {row.get('fiscalPeriod') or ''} {row.get('fiscalYear') or ''}"
        for field, label in (("dateStatus", "статус даты"), ("estimatedEps", "EPS прогноз"), ("actualEps", "EPS факт"),
                             ("estimatedRevenue", "выручка прогноз"), ("actualRevenue", "выручка факт")):
            if row.get(field) is not None:
                text += f" · {label}: {row[field]}"
    return escape(text)


def notification(old, new):
    row = (new or old)[0]
    title = "Новое событие" if not old else "Изменение события" if new else "Запись больше не отображается"
    kind = "Дивиденды" if row["kind"] == "dividends" else "Отчётность / выручка"
    lines = [f"<b>Binance Stock Calendar · {title}</b>", f"<b>{escape(row['symbol'])} · {kind}</b>", ""]
    if old:
        lines += ["Было:"] + [describe(r) for r in old[:5]]
    if new:
        lines += ["Стало:" if old else ""] + [describe(r) for r in new[:5]]
    if len(old) > 5 or len(new) > 5:
        lines.append("Показаны первые 5 записей; полный список в календаре.")
    lines.append(f'<a href="{PAGE_URL}?type={row["kind"]}">Календарь Binance</a>')
    result = []
    for line in lines[:-1]:
        if len("\n".join(result + [line])) > 3400:
            result.append("Дополнительные записи — в календаре.")
            break
        result.append(line)
    return "\n".join(result + [lines[-1]])


async def process_snapshot(state, snapshot, send, blacklist=()):
    if not state.get("initialized"):
        state.update(initialized=True, groups=snapshot["groups"], missing={})
        save_state(state, STATE_FILE)
        return
    previous = {"groups": state.get("groups", {})}
    missing = state.setdefault("missing", {})
    pending = list(changes(previous, snapshot, blacklist))
    changed_keys = {key for key, _, _ in pending}
    # Expired events and blacklisted symbols are advanced silently.
    for key in previous["groups"].keys() | snapshot["groups"].keys():
        if key not in changed_keys:
            if key in snapshot["groups"]:
                state["groups"][key] = snapshot["groups"][key]
            else:
                state["groups"].pop(key, None)
            missing.pop(key, None)
    sent = 0
    for key, old, new in pending:
        if not new:
            missing[key] = missing.get(key, 0) + 1
            if missing[key] < 2:
                continue
        if sent >= 20:
            break
        await send(notification(old, new))
        if new:
            state["groups"][key] = new
        else:
            state["groups"].pop(key, None)
        missing.pop(key, None)
        save_state(state, STATE_FILE)
        sent += 1
    save_state(state, STATE_FILE)


async def monitor(load_settings, send, kyiv_zone):
    state = load_state(STATE_FILE)
    while True:
        started = time.monotonic()
        try:
            settings = load_settings()
            if (settings.get("announcements_enabled") and settings.get("binance_stock_calendar_enabled", True)
                    and settings.get("binance_announcements_target_chat_id") is not None):
                snapshot = await asyncio.to_thread(fetch_calendar, datetime.now(kyiv_zone).date())
                current = load_settings()
                if not current.get("announcements_enabled") or not current.get("binance_stock_calendar_enabled", True):
                    await asyncio.sleep(max(1, POLL_SECONDS - (time.monotonic() - started)))
                    continue
                async def deliver(text):
                    await send(current, text)
                await process_snapshot(state, snapshot, deliver, current.get("stock_calendar_blacklist", []))
                HEALTH.update(checked_at=datetime.now(kyiv_zone).strftime("%d.%m.%Y %H:%M"), error=None, groups=len(snapshot["groups"]))
                logger.info("[BINANCE STOCK CALENDAR] Проверено групп событий: %s", len(snapshot["groups"]))
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            HEALTH["error"] = str(exc)[:180]
            logger.exception("[BINANCE STOCK CALENDAR] Проверка не завершена")
        await asyncio.sleep(max(1, POLL_SECONDS - (time.monotonic() - started)))
