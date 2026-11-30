import unittest
from unittest.mock import patch
from uuid import uuid4

from app.analytics_worker import process_month_task


class ProcessMonthTaskTests(unittest.TestCase):
    def setUp(self) -> None:
        self.payload = {
            "job_id": str(uuid4()),
            "month_start": "2025-01-01",
        }

    @patch("app.analytics_worker.persist_month_result")
    @patch("app.analytics_worker.calculate_month_balance")
    @patch("app.analytics_worker.month_task_needs_processing", return_value=False)
    def test_skips_obsolete_month_without_calculating(
        self, needs_processing, calculate, persist
    ) -> None:
        process_month_task(self.payload)

        needs_processing.assert_called_once()
        calculate.assert_not_called()
        persist.assert_not_called()

    @patch("app.analytics_worker.persist_month_result")
    @patch("app.analytics_worker.calculate_month_balance", return_value={"results": []})
    @patch("app.analytics_worker.month_task_needs_processing", return_value=True)
    def test_calculates_and_persists_active_month(
        self, needs_processing, calculate, persist
    ) -> None:
        process_month_task(self.payload)

        needs_processing.assert_called_once()
        calculate.assert_called_once()
        persist.assert_called_once()


if __name__ == "__main__":
    unittest.main()
