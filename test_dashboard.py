import unittest
import pandas as pd
from unittest.mock import patch
import multi_page_dashboard as app


class CoverageTests(unittest.TestCase):
    def test_recent_unknown_deadlines(self):
        today = pd.Timestamp.now("Africa/Kigali").tz_localize(None).normalize()
        old = today - pd.Timedelta(days=45)
        future = today + pd.Timedelta(days=4)
        df = pd.DataFrame({
            "deadline": [future, old, None, None, None, None],
            "posted_date": [old, today, today, old, None, None],
            "scraped_at": [today, today, old, today, today, old],
            "source": ["mifotra", "expired", "unjobs", "stale", "jobwebrwanda", "old"],
        })
        df["time_to_deadline"] = df.deadline - today
        df["days_to_deadline"] = df.time_to_deadline.dt.days
        self.assertEqual(app.visible_listings(df).source.tolist(), ["mifotra", "unjobs", "jobwebrwanda"])
        with patch.object(app, "get_jobs_data", return_value=df):
            for mode, num in [("unknown", 2), ("dated", 1), ("7", 1), ("all", 3)]:
                with patch.object(app, "_deadline_presentation", return_value=(None, None)) as render:
                    app.update_job_cards("", "all", "all", "all", mode, "deadline", 0, 0, [], [], 12)
                    self.assertEqual(render.call_count, num)
