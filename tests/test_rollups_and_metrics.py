import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from netpulse.core.enums import FaultCode
from netpulse.storage.database import Database
from netpulse.storage.metrics_store import (
    DAILY_RETENTION_DAYS,
    EVENT_RETENTION_DAYS,
    MINUTE_RETENTION_DAYS,
    EventStore,
    MetricsStore,
)
from netpulse.storage.ring_buffer import Sample
from netpulse.storage.rollups import (
    MinuteRow,
    aggregate_day,
    aggregate_minute,
    day_bucket,
    nearest_rank_p95,
)

DAY = 86_400
T0 = 1_794_441_600  # 2026-11-12T00:00:00Z, a UTC day boundary


def utc(epoch: int) -> datetime:
    return datetime.fromtimestamp(epoch, timezone.utc)


class NearestRankTests(unittest.TestCase):
    def test_known_ranks(self):
        self.assertIsNone(nearest_rank_p95([]))
        self.assertEqual(nearest_rank_p95([7.0]), 7.0)
        self.assertEqual(nearest_rank_p95(list(map(float, range(1, 21)))), 19.0)  # ceil(19.0) = 19
        self.assertEqual(nearest_rank_p95(list(map(float, range(1, 22)))), 20.0)  # ceil(19.95) = 20
        self.assertEqual(nearest_rank_p95(list(map(float, range(1, 101)))), 95.0)
        self.assertEqual(nearest_rank_p95([3.0, 1.0, 2.0]), 3.0)

    def test_input_order_does_not_matter(self):
        values = [5.0, 1.0, 9.0, 3.0, 7.0]
        self.assertEqual(nearest_rank_p95(values), nearest_rank_p95(sorted(values)))


class MinuteAggregationTests(unittest.TestCase):
    def test_no_observations_yields_none(self):
        self.assertIsNone(aggregate_minute(T0, []))
        self.assertIsNone(aggregate_minute(T0, [Sample(T0 + 60, 1.0, 1.0)]))

    def test_means_min_and_p95_use_successful_measurements_only(self):
        samples = [Sample(T0 + i, float(i + 1), float(10 * (i + 1))) for i in range(10)]
        samples.append(Sample(T0 + 10, None, None))  # failed gateway and external probe
        row = aggregate_minute(T0, samples)
        self.assertEqual(row.gw_min_ms, 1.0)
        self.assertAlmostEqual(row.gw_avg_ms, 5.5)
        self.assertEqual(row.gw_p95_ms, 10.0)
        self.assertAlmostEqual(row.ext_avg_ms, 55.0)
        self.assertEqual(row.ext_p95_ms, 100.0)
        self.assertAlmostEqual(row.loss_pct, 100 / 11)

    def test_all_failed_minute_is_100_percent_loss_with_null_rtt(self):
        row = aggregate_minute(T0, [Sample(T0 + i, None, None) for i in range(5)])
        self.assertEqual(row.loss_pct, 100.0)
        for value in (row.gw_min_ms, row.gw_avg_ms, row.gw_p95_ms, row.ext_avg_ms, row.ext_p95_ms):
            self.assertIsNone(value)

    def test_loss_counts_only_primary_external_attempts(self):
        samples = [
            Sample(T0, 1.0, 5.0, ext_secondary_ms=None),  # secondary failure is ignored
            Sample(T0 + 1, 1.0, None, ext_secondary_ms=9.0),
            Sample(T0 + 2, 1.0, None, ext_primary_attempted=False),  # never attempted
        ]
        self.assertAlmostEqual(aggregate_minute(T0, samples).loss_pct, 50.0)

    def test_no_primary_attempts_means_null_loss(self):
        row = aggregate_minute(T0, [Sample(T0, 1.0, None, ext_primary_attempted=False)])
        self.assertIsNone(row.loss_pct)
        self.assertIsNone(row.ext_avg_ms)

    def test_dns_average_uses_successful_dns_only(self):
        samples = [
            Sample(T0, 1.0, 1.0, dns_ms=20.0, dns_attempted=True),
            Sample(T0 + 5, 1.0, 1.0, dns_ms=None, dns_attempted=True),
            Sample(T0 + 10, 1.0, 1.0, dns_ms=40.0, dns_attempted=True),
            Sample(T0 + 11, 1.0, 1.0),
        ]
        self.assertAlmostEqual(aggregate_minute(T0, samples).dns_avg_ms, 30.0)
        self.assertIsNone(aggregate_minute(T0, [Sample(T0, 1.0, 1.0)]).dns_avg_ms)


class DailyAggregationTests(unittest.TestCase):
    def minutes(self):
        return [
            MinuteRow(T0 + 60 * i, 1.0, g, g, e, e, None, loss)
            for i, (g, e, loss) in enumerate(
                [(10.0, 20.0, 0.0), (20.0, 40.0, 50.0), (None, None, 100.0), (30.0, 60.0, None)]
            )
        ]

    def test_equal_weight_means_and_p95_of_minute_averages(self):
        row = aggregate_day(T0, self.minutes(), total_outage_sec=0)
        self.assertAlmostEqual(row.gw_avg_ms, 20.0)
        self.assertAlmostEqual(row.ext_avg_ms, 40.0)
        self.assertEqual(row.ext_p95_ms, 60.0)  # nearest rank over [20, 40, 60]
        self.assertAlmostEqual(row.loss_pct, 50.0)

    def test_missing_values_stay_null_and_outage_defaults_to_zero(self):
        row = aggregate_day(T0 + DAY, [], total_outage_sec=0)
        self.assertEqual((row.gw_avg_ms, row.ext_avg_ms, row.ext_p95_ms, row.loss_pct), (None,) * 4)
        self.assertEqual(row.total_outage_sec, 0)

    def test_minutes_from_other_days_are_ignored(self):
        other = MinuteRow(T0 - 60, 1.0, 999.0, 999.0, 999.0, 999.0, None, 0.0)
        row = aggregate_day(T0, [*self.minutes(), other], 0)
        self.assertAlmostEqual(row.gw_avg_ms, 20.0)


class StoreTestCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.db = Database(Path(self._tmp.name) / "netpulse.db")
        self.db.open()
        self.addCleanup(self.db.close)
        self.metrics = MetricsStore(self.db)
        self.events = EventStore(self.db, self.metrics)

    def add_event(self, code, start, duration_sec, *, resolve=True):
        event_id = self.events.open_event(
            fault_code=code,
            confidence="HIGH",
            start_time=utc(start),
            evidence_json='{"schema_version":1,"signals":[]}',
            summary=None,
        )
        if resolve:
            self.events.close_event(
                event_id,
                end_time=utc(start + duration_sec),
                duration_ms=duration_sec * 1000,
                duration_sec=duration_sec,
            )
        return event_id

    def count(self, table):
        with self.db.read() as conn:
            return conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]


class MinuteStoreTests(StoreTestCase):
    def test_upsert_is_idempotent(self):
        row = MinuteRow(T0, 1.0, 2.0, 3.0, 4.0, 5.0, None, 0.0)
        self.metrics.upsert_minute(row)
        self.metrics.upsert_minute(MinuteRow(T0, 9.0, 2.0, 3.0, 4.0, 5.0, None, 0.0))
        self.assertEqual(self.count("ping_agg_1m"), 1)
        self.assertEqual(self.metrics.get_minute(T0).gw_min_ms, 9.0)
        self.assertIsNone(self.metrics.get_minute(T0 + 60))


class DailyRecomputeTests(StoreTestCase):
    def seed_minutes(self, day):
        for i in range(3):
            self.metrics.upsert_minute(MinuteRow(day + 60 * i, 1.0, 10.0, 10.0, 20.0, 20.0, None, 0.0))

    def test_same_day_event_does_not_freeze_incomplete_daily_rollup(self):
        self.seed_minutes(T0)
        self.add_event(FaultCode.ISP_OUTAGE, T0 + 100, 30)
        self.assertIsNone(self.metrics.get_daily(T0))
        self.metrics.upsert_minute(
            MinuteRow(T0 + 180, 1.0, 90.0, 90.0, 20.0, 20.0, None, 0.0)
        )
        self.assertIn(T0, self.metrics.pending_daily_days(T0 + DAY))
        row = self.metrics.recompute_daily(T0)
        self.assertEqual(row.gw_avg_ms, 30.0)
        self.assertEqual(row.total_outage_sec, 30)

    def test_late_event_preserves_daily_averages_after_partial_pruning(self):
        self.seed_minutes(T0)
        self.metrics.recompute_daily(T0)
        with self.db.write() as conn:
            conn.execute("DELETE FROM ping_agg_1m WHERE ts_minute = ?", (T0,))
            conn.execute("UPDATE ping_agg_1m SET gw_avg_ms = 90.0 WHERE ts_minute = ?", (T0 + 60,))
        self.add_event(FaultCode.ISP_OUTAGE, T0 + 100, 25)
        row = self.metrics.get_daily(T0)
        self.assertEqual(row.gw_avg_ms, 10.0)
        self.assertEqual(row.total_outage_sec, 25)

    def test_outage_sums_only_resolved_outage_faults_by_start_day(self):
        self.seed_minutes(T0)
        self.add_event(FaultCode.ISP_OUTAGE, T0 + 100, 30)
        self.add_event(FaultCode.LOCAL_WIFI_DROP, T0 + 200, 20)
        self.add_event(FaultCode.ROUTER_HANG, T0 + 200, 10)  # overlapping faults count separately
        self.add_event(FaultCode.DNS_FAILURE, T0 + 300, 99)  # not an outage fault
        self.add_event(FaultCode.ISP_OUTAGE, T0 + 400, 77, resolve=False)  # still open
        self.add_event(FaultCode.ISP_OUTAGE, T0 + DAY - 5, 50)  # starts on this day, ends next
        self.add_event(FaultCode.ISP_OUTAGE, T0 + DAY + 5, 5)  # next day
        row = self.metrics.recompute_daily(T0)
        self.assertEqual(row.total_outage_sec, 30 + 20 + 10 + 50)
        self.assertAlmostEqual(row.gw_avg_ms, 10.0)

    def test_zero_outage_when_no_events(self):
        self.seed_minutes(T0)
        self.assertEqual(self.metrics.recompute_daily(T0).total_outage_sec, 0)

    def test_nothing_to_summarize_creates_no_row(self):
        self.assertIsNone(self.metrics.recompute_daily(T0))
        self.assertEqual(self.count("ping_agg_daily"), 0)

    def test_late_arriving_resolved_event_updates_existing_daily_row(self):
        self.seed_minutes(T0)
        event_id = self.add_event(FaultCode.ISP_OUTAGE, T0 + 100, 10, resolve=False)
        self.metrics.recompute_daily(T0)
        self.assertEqual(self.metrics.get_daily(T0).total_outage_sec, 0)
        self.events.close_event(event_id, end_time=utc(T0 + 130), duration_ms=29_600, duration_sec=30)
        self.assertEqual(self.metrics.get_daily(T0).total_outage_sec, 30)

    def test_pruned_minute_rows_keep_existing_daily_averages(self):
        self.seed_minutes(T0)
        self.metrics.recompute_daily(T0)
        with self.db.write() as conn:
            conn.execute("DELETE FROM ping_agg_1m")
        self.add_event(FaultCode.ISP_OUTAGE, T0 + 100, 25)
        row = self.metrics.get_daily(T0)
        self.assertAlmostEqual(row.gw_avg_ms, 10.0)
        self.assertEqual(row.total_outage_sec, 25)

    def test_pending_days_excludes_today_and_existing_rows(self):
        for day in (T0 - 2 * DAY, T0 - DAY, T0):
            self.seed_minutes(day)
        self.metrics.recompute_daily(T0 - 2 * DAY)
        self.assertEqual(self.metrics.pending_daily_days(T0), [T0 - DAY])


class EventStoreTests(StoreTestCase):
    def test_event_round_trip_uses_rfc3339_and_start_epoch(self):
        event_id = self.add_event(FaultCode.ISP_OUTAGE, T0 + 5, 12)
        with self.db.read() as conn:
            row = conn.execute("SELECT * FROM anomaly_events WHERE id = ?", (event_id,)).fetchone()
        self.assertEqual(row["ts_epoch"], T0 + 5)
        self.assertEqual(row["start_time"], "2026-11-12T00:00:05Z")
        self.assertEqual(row["end_time"], "2026-11-12T00:00:17Z")
        self.assertEqual((row["duration_ms"], row["duration_sec"]), (12_000, 12))

    def test_closing_twice_or_unknown_event_is_an_error(self):
        event_id = self.add_event(FaultCode.ISP_OUTAGE, T0, 5)
        with self.assertRaises(LookupError):
            self.events.close_event(event_id, end_time=utc(T0 + 9), duration_ms=1, duration_sec=1)
        with self.assertRaises(LookupError):
            self.events.close_event(9999, end_time=utc(T0), duration_ms=1, duration_sec=1)

    def test_negative_durations_are_rejected_and_event_stays_open(self):
        event_id = self.add_event(FaultCode.ISP_OUTAGE, T0, 5, resolve=False)
        with self.assertRaises(ValueError):
            self.events.close_event(event_id, end_time=utc(T0), duration_ms=-1, duration_sec=0)
        with self.db.read() as conn:
            end = conn.execute("SELECT end_time FROM anomaly_events WHERE id=?", (event_id,)).fetchone()[0]
        self.assertIsNone(end)


class RetentionTests(StoreTestCase):
    NOW = T0 + 100 * DAY

    def test_each_tier_uses_its_own_cutoff(self):
        today = day_bucket(self.NOW)
        old_minute = today - MINUTE_RETENTION_DAYS * DAY
        for ts in (old_minute - 60, old_minute, old_minute + 60):
            self.metrics.upsert_minute(MinuteRow(ts, 1.0, 1.0, 1.0, 1.0, 1.0, None, 0.0))
        with self.db.write() as conn:
            for ts in (today - DAILY_RETENTION_DAYS * DAY - DAY, today - DAILY_RETENTION_DAYS * DAY):
                conn.execute("INSERT INTO ping_agg_daily VALUES (?,1,1,1,0,0)", (ts,))
        self.add_event(FaultCode.ISP_OUTAGE, today - EVENT_RETENTION_DAYS * DAY - 1, 5)
        self.add_event(FaultCode.ISP_OUTAGE, today - EVENT_RETENTION_DAYS * DAY, 5)
        report = self.metrics.prune_by_age(self.NOW)
        self.assertEqual((report.minute_rows, report.daily_rows, report.events), (1, 1, 1))
        self.assertEqual(self.count("ping_agg_1m"), 2)
        self.assertEqual(self.count("ping_agg_daily"), 1)
        self.assertEqual(self.count("anomaly_events"), 1)

    def test_events_outlive_minute_rollups(self):
        start = self.NOW - 60 * DAY  # well past 30-day metric retention
        self.metrics.upsert_minute(MinuteRow(start, 1.0, 1.0, 1.0, 1.0, 1.0, None, 0.0))
        self.add_event(FaultCode.ISP_OUTAGE, start, 10)
        self.metrics.prune_by_age(self.NOW)
        self.assertEqual(self.count("ping_agg_1m"), 0)
        self.assertEqual(self.count("anomaly_events"), 1)


if __name__ == "__main__":
    unittest.main()
