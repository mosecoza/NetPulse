import unittest
from datetime import datetime, timedelta, timezone

from support import ManualClock

from netpulse.core.clock import (
    ClockGuard,
    Deadline,
    MonotonicRegressionError,
    SystemClock,
    format_rfc3339,
    utc_epoch,
)


class FormattingTests(unittest.TestCase):
    def test_rfc3339_utc_second_precision(self):
        moment = datetime(2026, 11, 11, 15, 30, 0, 999_999, tzinfo=timezone.utc)
        self.assertEqual(format_rfc3339(moment), "2026-11-11T15:30:00Z")

    def test_offset_is_converted_to_utc(self):
        moment = datetime(2026, 11, 11, 17, 30, 0, tzinfo=timezone(timedelta(hours=2)))
        self.assertEqual(format_rfc3339(moment), "2026-11-11T15:30:00Z")
        self.assertEqual(utc_epoch(moment), 1794411000)

    def test_naive_datetimes_are_rejected(self):
        naive = datetime(2026, 11, 11, 15, 30, 0)
        with self.assertRaises(ValueError):
            format_rfc3339(naive)
        with self.assertRaises(ValueError):
            utc_epoch(naive)

    def test_system_clock_is_aware_utc(self):
        self.assertEqual(SystemClock().utc_now().utcoffset(), timedelta(0))


class WallClockStepTests(unittest.TestCase):
    def setUp(self):
        self.clock = ManualClock()
        self.guard = ClockGuard(self.clock)

    def test_normal_progress_is_silent(self):
        self.clock.advance(30)
        with self.assertNoLogs("netpulse.core.clock", "WARNING"):
            self.assertIsNone(self.guard.check_wall_clock())

    def test_backward_step_over_threshold_warns_without_touching_timers(self):
        start = self.guard.monotonic()
        self.clock.advance(10)
        self.clock.step_wall(-300)
        with self.assertLogs("netpulse.core.clock", "WARNING") as logs:
            step = self.guard.check_wall_clock()
        self.assertAlmostEqual(step, -300.0)
        self.assertIn("wall clock stepped backward", logs.output[0])
        self.assertAlmostEqual(self.guard.elapsed_since(start), 10.0)
        self.assertFalse(self.guard.critical_tripped)

    def test_backward_step_is_reported_once(self):
        self.clock.step_wall(-300)
        with self.assertLogs("netpulse.core.clock", "WARNING"):
            self.guard.check_wall_clock()
        self.clock.advance(1)
        with self.assertNoLogs("netpulse.core.clock", "WARNING"):
            self.assertIsNone(self.guard.check_wall_clock())

    def test_small_backward_step_is_ignored(self):
        self.clock.step_wall(-4.9)
        with self.assertNoLogs("netpulse.core.clock", "WARNING"):
            self.assertIsNone(self.guard.check_wall_clock())

    def test_forward_jump_does_not_change_elapsed_time(self):
        start = self.guard.monotonic()
        self.clock.advance(3)
        self.clock.step_wall(+300)
        self.assertIsNone(self.guard.check_wall_clock())
        self.assertAlmostEqual(self.guard.elapsed_since(start), 3.0)


class MonotonicRegressionTests(unittest.TestCase):
    def test_regression_fails_safely_once(self):
        clock = ManualClock()
        calls = []
        guard = ClockGuard(clock, on_critical=lambda: calls.append(1))
        guard.monotonic()
        clock.mono -= 5
        with self.assertLogs("netpulse.core.clock", "CRITICAL"):
            with self.assertRaises(MonotonicRegressionError):
                guard.monotonic()
        self.assertTrue(guard.critical_tripped)
        self.assertEqual(calls, [1])
        # A second failure still raises but does not repeat the critical action.
        with self.assertRaises(MonotonicRegressionError):
            guard.monotonic()
        self.assertEqual(calls, [1])

    def test_negative_delta_never_produces_a_duration(self):
        clock = ManualClock()
        guard = ClockGuard(clock)
        start = guard.monotonic() + 100.0  # start is "in the future"
        with self.assertLogs("netpulse.core.clock", "CRITICAL"):
            with self.assertRaises(MonotonicRegressionError):
                guard.elapsed_since(start)


class DeadlineTests(unittest.TestCase):
    def test_deadline_uses_monotonic_time_not_wall_clock(self):
        clock = ManualClock()
        guard = ClockGuard(clock)
        deadline = Deadline(guard, 900)
        clock.advance(100)
        clock.step_wall(7200)  # +2 h wall-clock jump must not expire the window
        self.assertFalse(deadline.expired())
        self.assertAlmostEqual(deadline.remaining(), 800.0)
        clock.advance(800)
        self.assertTrue(deadline.expired())

    def test_backward_wall_step_does_not_extend_deadline(self):
        clock = ManualClock()
        deadline = Deadline(ClockGuard(clock), 10)
        clock.advance(10)
        clock.step_wall(-300)
        self.assertTrue(deadline.expired())

    def test_negative_duration_rejected(self):
        with self.assertRaises(ValueError):
            Deadline(ClockGuard(ManualClock()), -1)


if __name__ == "__main__":
    unittest.main()
