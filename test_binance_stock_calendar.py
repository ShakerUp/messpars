import copy
from datetime import date
import unittest
from unittest.mock import AsyncMock, patch

import binance_stock_calendar as calendar


def event(amount="1.12", ex_date="2026-12-15", payment="2026-12-20"):
    return {"symbol": "BX", "assetCode": "EQ_BX", "exDividendDate": ex_date,
            "paymentDate": payment, "dividendAmount": amount, "currency": "USD"}


def snapshot(rows):
    groups = {"dividends:EQ_BX": calendar.parse_events({"code": "000000", "data": rows}, "dividends")} if rows else {}
    return {"start": "2026-12-06", "end": "2027-03-13", "groups": groups}


class CalendarTests(unittest.TestCase):
    def test_bad_payload_is_not_an_empty_calendar(self):
        for payload in ({"code": "000002", "data": []}, {"code": "000000", "data": None},
                        {"code": "000000", "data": [{"symbol": "BX"}]}):
            with self.assertRaises(ValueError):
                calendar.parse_events(payload, "dividends")

    def test_weekly_queries_and_same_day_multiple_dividends(self):
        calls = []
        def get(url, params):
            first = date.fromisoformat(params["startDate"])
            last = date.fromisoformat(params["endDate"])
            self.assertLessEqual((last - first).days, 6)
            self.assertEqual(params["market"], "US")
            calls.append(params)
            if "/dividends/" in url and first <= date(2026, 12, 15) <= last:
                return {"code": "000000", "data": [event("1.1200"), event("0.2")]}
            return {"code": "000000", "data": []}
        data = calendar.fetch_calendar(date(2026, 12, 13), get)
        self.assertEqual(len(data["groups"]["dividends:EQ_BX"]), 2)
        self.assertEqual(data["end"], "2027-03-13")
        self.assertGreater(len(calls), 2)

    def test_real_business_fields_are_detected_not_numeric_formatting(self):
        old = snapshot([event("1.12000")])
        self.assertEqual(list(calendar.changes(old, snapshot([event("1.12")]))), [])
        changed = list(calendar.changes(old, snapshot([event("1.2", payment="2026-12-21")])))
        text = calendar.notification(changed[0][1], changed[0][2])
        self.assertIn("2026-12-20", text)
        self.assertIn("2026-12-21", text)
        self.assertEqual(list(calendar.changes(old, snapshot([event("1.2")]), ["BX"])), [])

    def test_partial_api_failure_does_not_return_partial_snapshot(self):
        def get(url, params):
            if "/earnings/" in url:
                return {"code": "000002", "data": None}
            return {"code": "000000", "data": [event()]}
        with self.assertRaises(ValueError):
            calendar.fetch_calendar(date(2026, 12, 13), get)

    def test_report_estimates_and_results_are_compared(self):
        raw = {"symbol": "BX", "assetCode": "EQ_BX", "date": "2026-12-15", "estimatedEps": "1.20"}
        old = calendar.parse_events({"code": "000000", "data": [raw]}, "earnings")
        new = calendar.parse_events({"code": "000000", "data": [{**raw, "actualEps": "1.5", "actualRevenue": "123456"}]}, "earnings")
        text = calendar.notification(old, new)
        self.assertIn("EPS факт: 1.5", text)
        self.assertIn("выручка факт: 123456", text)


class CalendarWorkerTests(unittest.IsolatedAsyncioTestCase):
    async def test_event_appearing_after_empty_baseline_is_not_missed(self):
        state = {}
        send = AsyncMock()
        with patch.object(calendar, "save_state"):
            await calendar.process_snapshot(state, snapshot([]), send)
            await calendar.process_snapshot(state, snapshot([event()]), send)
        self.assertEqual(send.await_count, 1)
        self.assertIn("Новое событие", send.await_args.args[0])

    async def test_baseline_changes_retry_and_no_replay_after_restart(self):
        state = {}
        send = AsyncMock()
        with patch.object(calendar, "save_state"):
            await calendar.process_snapshot(state, snapshot([event()]), send)
            send.assert_not_awaited()
            new = snapshot([event("1.5")])
            send.side_effect = RuntimeError("delivery failed")
            with self.assertRaises(RuntimeError):
                await calendar.process_snapshot(state, new, send)
            self.assertEqual(state["groups"]["dividends:EQ_BX"][0]["dividendAmount"], "1.12")
            send.side_effect = None
            await calendar.process_snapshot(state, new, send)
            self.assertEqual(send.await_count, 2)
            await calendar.process_snapshot(copy.deepcopy(state), new, send)
            self.assertEqual(send.await_count, 2)

    async def test_expired_records_are_not_deletions_and_missing_needs_two_checks(self):
        state = {"initialized": True, "groups": snapshot([event()])["groups"]}
        send = AsyncMock()
        with patch.object(calendar, "save_state"):
            await calendar.process_snapshot(state, snapshot([]), send)
            send.assert_not_awaited()
            await calendar.process_snapshot(state, snapshot([]), send)
            self.assertEqual(send.await_count, 1)
            state = {"initialized": True, "groups": snapshot([event()])["groups"]}
            expired = {**snapshot([]), "start": "2026-12-16"}
            await calendar.process_snapshot(state, expired, send)
            self.assertEqual(send.await_count, 1)


if __name__ == "__main__":
    unittest.main()
