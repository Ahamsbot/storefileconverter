import unittest
from datetime import datetime, timedelta, timezone

from tests.fakemongo import FakeDB  # must come before app imports
from tests.test_config import good_env
from app.alerts import Alerts
from app.config import load_config
from app.forwarder import add_alert
from app.models.db import Database

NOW = datetime(2026, 12, 31, 12, 0, tzinfo=timezone.utc)


class AlertTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.db, self.sent, self.fail = Database(FakeDB()), [], False
        await self.db.set_setting("userbot_heartbeat", NOW)

        async def send(text):
            if self.fail:
                raise OSError("offline")
            self.sent.append(text)

        self.alerts = Alerts(load_config(good_env()), self.db, None, send)

    async def test_lost_heartbeat_raises_once_and_recovers(self):
        for minutes in (10, 11, 12):
            await self.alerts.cycle(NOW + timedelta(minutes=minutes))
        self.assertEqual(len(self.sent), 1)
        await self.db.set_setting("userbot_heartbeat", NOW + timedelta(minutes=13))
        await self.alerts.cycle(NOW + timedelta(minutes=13))
        self.assertIn("Recovered", self.sent[-1])

    async def test_failed_send_is_retried(self):
        self.fail = True
        await self.alerts.conditions(NOW + timedelta(hours=1))
        self.fail = False
        await self.alerts.conditions(NOW + timedelta(hours=1))
        self.assertEqual(len(self.sent), 1)

    async def test_repeated_events_are_grouped(self):
        for _ in range(3):
            await add_alert(self.db, "backup", "backup failed")
        await self.alerts.events()
        await self.alerts.events()
        self.assertEqual(self.sent, ["⚠️ backup failed (x3)"])

    async def test_low_stock(self):
        await self.db.upsert_target(-1001, {"active": True,
                                            "slots": [{"time": "21:00", "count": 10}]})
        self.assertIn("0.0 day", (await self.alerts.stock(NOW))[1])


if __name__ == "__main__":
    unittest.main()
