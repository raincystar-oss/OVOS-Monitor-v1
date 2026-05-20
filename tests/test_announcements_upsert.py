from __future__ import annotations

import sqlite3
import sys
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ovos_monitor.db import AnnouncementForUpsert, initialize_schema, upsert_announcement


class AnnouncementUpsertTests(unittest.TestCase):
    def setUp(self) -> None:
        self.conn = sqlite3.connect(":memory:")
        self.conn.row_factory = sqlite3.Row
        initialize_schema(self.conn)

    def tearDown(self) -> None:
        self.conn.close()

    def test_last_changed_at_is_set_for_new_and_preserved_for_unchanged(self) -> None:
        item = AnnouncementForUpsert(
            source_name="ovos",
            post_url="https://o-v-o-s.ru/test/1",
            title="Project 1",
            published_at="2026-04-11",
            region="Test Region",
            customer="Test Customer",
        )

        state = upsert_announcement(self.conn, item, "2026-04-11T08:00:00+00:00")
        self.assertEqual(state, "new")

        state = upsert_announcement(self.conn, item, "2026-04-11T09:00:00+00:00")
        self.assertEqual(state, "unchanged")

        row = self.conn.execute(
            "SELECT first_seen_at, last_changed_at, last_seen_at FROM announcements WHERE post_url = ?",
            (item.post_url,),
        ).fetchone()
        self.assertEqual(row["first_seen_at"], "2026-04-11T08:00:00+00:00")
        self.assertEqual(row["last_changed_at"], "2026-04-11T08:00:00+00:00")
        self.assertEqual(row["last_seen_at"], "2026-04-11T09:00:00+00:00")

    def test_last_changed_at_is_updated_for_changed_notice(self) -> None:
        original = AnnouncementForUpsert(
            source_name="ovos",
            post_url="https://o-v-o-s.ru/test/2",
            title="Project 2",
            published_at="2026-04-11",
            region="Test Region",
            customer="Test Customer",
        )
        updated = AnnouncementForUpsert(
            source_name="ovos",
            post_url="https://o-v-o-s.ru/test/2-updated",
            title="Project 2",
            published_at="2026-04-12",
            region="Test Region",
            customer="Test Customer",
        )

        upsert_announcement(self.conn, original, "2026-04-11T08:00:00+00:00")
        state = upsert_announcement(self.conn, updated, "2026-04-11T10:00:00+00:00")

        row = self.conn.execute(
            "SELECT last_changed_at, last_seen_at, refresh_reason FROM announcements WHERE title = ?",
            ("Project 2",),
        ).fetchone()
        self.assertEqual(state, "updated")
        self.assertEqual(row["last_changed_at"], "2026-04-11T10:00:00+00:00")
        self.assertEqual(row["last_seen_at"], "2026-04-11T10:00:00+00:00")
        self.assertEqual(row["refresh_reason"], "duplicate_logical_key_new_post_url")


if __name__ == "__main__":
    unittest.main()
