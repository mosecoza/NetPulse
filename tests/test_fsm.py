"""Module A: observations, evidence, fault rules and the diagnostic state machine."""

from __future__ import annotations

import math
import unittest
from datetime import datetime

from diag_support import (
    DOWN,
    ICMP_ONLY_DOWN,
    OUTAGE_TICK,
    UP,
    Harness,
    dns,
    external,
    wifi,
)

from netpulse.core.clock import MonotonicRegressionError
from netpulse.core.enums import ConfidenceLevel, FaultCode, SignalCode, SystemState
from netpulse.diagnostics.engine import DiagnosticEngine
from netpulse.diagnostics.events import FaultOpened, FaultResolved, TransientAnomaly
from netpulse.diagnostics.evidence import (
    EvidenceError,
    Signal,
    build_evidence,
    confidence_for,
    validate_evidence,
)
from netpulse.diagnostics.observation import ExternalProbe, Observation


def state_of(harness: Harness, code: FaultCode) -> SystemState:
    return harness.engine.fault_states[code]


def opened_codes(harness: Harness) -> list[FaultCode]:
    return [event.fault_code for event in harness.opened]


def dns_round(harness: Harness, system_ok: bool, doh_ok: bool = True, **fields: object) -> None:
    """One 5 s DNS cycle: a DNS sample on the first tick, then four ticks without."""
    harness.tick(dns=dns(system_ok, doh_ok), **fields)
    for _ in range(4):
        harness.tick(**fields)


LOCAL_WIFI_DROP_TICK = {
    "gateway_rtt_ms": None,
    "primary": DOWN,
    "secondary": DOWN,
    "wifi": wifi(connected=False, rssi_dbm=None),
}
ROUTER_HANG_TICK = {"gateway_rtt_ms": None, "wifi": wifi(True, -60), "arp_ok": False}
WIFI_CONGESTION_TICK = {
    "gateway_rtt_ms": 120.0,
    "primary": external(130.0),
    "secondary": external(130.0),
}
ISP_CONGESTION_TICK = {
    "gateway_rtt_ms": 3.0,
    "primary": external(160.0),
    "secondary": external(160.0),
}


class ObservationTests(unittest.TestCase):
    def test_invalid_timings_and_round_trip_times_are_rejected(self) -> None:
        harness = Harness()
        for value in (float("nan"), float("inf"), -1.0):
            with self.subTest(gateway=value), self.assertRaises(ValueError):
                harness.tick(gateway_rtt_ms=value)
            with self.subTest(external=value), self.assertRaises(ValueError):
                ExternalProbe(value)
        harness.clock.mono = float("nan")
        with self.assertRaises(ValueError):
            harness.tick()
        harness.clock.mono = 1000.0
        harness.tick()
        self.assertEqual(harness.engine.state, SystemState.HEALTHY)

    def test_external_probe_rtt_prefers_icmp_then_tcp(self) -> None:
        self.assertEqual(ExternalProbe(12.0).rtt_ms, 12.0)
        self.assertEqual(ICMP_ONLY_DOWN.rtt_ms, 25.0)
        self.assertIsNone(DOWN.rtt_ms)
        self.assertTrue(DOWN.fully_failed)
        self.assertFalse(ICMP_ONLY_DOWN.fully_failed)
        self.assertFalse(ExternalProbe(None).fully_failed)

    def test_tcp_rtt_requires_attempt(self) -> None:
        with self.assertRaises(ValueError):
            ExternalProbe(None, tcp_rtt_ms=10.0, tcp_attempted=False)

    def test_naive_timestamp_rejected(self) -> None:
        with self.assertRaises(ValueError):
            Observation(datetime(2026, 1, 1), 1.0, 3.0, UP, UP)


class GateSimulationTests(unittest.TestCase):
    """SPEC section 10, Phase 1, Gate 1 (an ISP outage is the gateway-healthy drop)."""

    def test_two_of_five_timeouts_enter_suspect_then_transient_without_fault(self) -> None:
        harness = Harness()
        harness.feed("FF", OUTAGE_TICK)
        self.assertEqual(harness.engine.state, SystemState.SUSPECT)
        harness.feed(".", OUTAGE_TICK)
        self.assertEqual(harness.engine.state, SystemState.SUSPECT)
        self.assertEqual(harness.events, [])
        harness.feed(".", OUTAGE_TICK)
        self.assertEqual(harness.engine.state, SystemState.HEALTHY)
        self.assertEqual(
            harness.events, [TransientAnomaly(FaultCode.ISP_OUTAGE, harness.tick_times[0])]
        )
        harness.feed("." * 5, OUTAGE_TICK)
        self.assertEqual(harness.opened, [])

    def test_sustained_four_of_five_then_ten_successes_open_and_resolve_once(self) -> None:
        harness = Harness()
        harness.feed("FFFF.", OUTAGE_TICK)
        self.assertEqual(harness.opened, [])
        harness.feed("F", OUTAGE_TICK)
        self.assertEqual(len(harness.opened), 1)
        self.assertEqual(harness.engine.state, SystemState.ACTIVE_FAULT)

        harness.feed("." * 9, OUTAGE_TICK)
        self.assertEqual(harness.resolved, [])
        self.assertEqual(harness.engine.state, SystemState.RECOVERING)
        harness.feed(".", OUTAGE_TICK)
        harness.feed("." * 10, OUTAGE_TICK)

        self.assertEqual(len(harness.opened), 1)
        self.assertEqual(len(harness.resolved), 1)
        self.assertEqual(harness.engine.state, SystemState.HEALTHY)
        opened, resolved = harness.opened[0], harness.resolved[0]
        validate_evidence(opened.evidence)
        self.assertEqual(opened.evidence["schema_version"], 1)
        self.assertEqual(opened.fault_code, FaultCode.ISP_OUTAGE)
        self.assertEqual(opened.start_time, harness.tick_times[0])
        self.assertEqual(resolved.start_time, harness.tick_times[0])
        self.assertEqual(resolved.end_time, harness.tick_times[6])
        self.assertEqual((resolved.duration_ms, resolved.duration_sec), (6000, 6))

    def test_resolved_is_emitted_on_the_tenth_healthy_sample(self) -> None:
        harness = Harness()
        harness.feed("FFFFFF", OUTAGE_TICK)
        for _ in range(9):
            self.assertEqual(harness.tick(), [])
        events = harness.tick()
        self.assertEqual([type(event) for event in events], [FaultResolved])


class IspOutageRuleTests(unittest.TestCase):
    def test_fires_after_five_seconds_and_not_one_sample_before(self) -> None:
        harness = Harness()
        harness.feed("FFFFF", OUTAGE_TICK)
        self.assertEqual(harness.opened, [])
        self.assertEqual(state_of(harness, FaultCode.ISP_OUTAGE), SystemState.SUSPECT)
        harness.feed("F", OUTAGE_TICK)
        self.assertEqual(opened_codes(harness), [FaultCode.ISP_OUTAGE])

    def test_spec_evidence_values(self) -> None:
        harness = Harness()
        harness.feed("FFFFFF", OUTAGE_TICK)
        self.assertEqual(
            harness.opened[0].evidence,
            {
                "schema_version": 1,
                "signals": [
                    {"code": "GATEWAY_OK", "observed_value": 3.0, "threshold": 15.0, "unit": "ms"},
                    {
                        "code": "EXT_ICMP_TIMEOUT",
                        "observed_value": 100.0,
                        "threshold": 80.0,
                        "unit": "loss_pct",
                    },
                    {
                        "code": "EXT_TCP443_TIMEOUT",
                        "observed_value": 100.0,
                        "threshold": 80.0,
                        "unit": "loss_pct",
                    },
                ],
            },
        )

    def test_gateway_threshold_is_exclusive_at_15_ms(self) -> None:
        for rtt, expect_fault in ((14.9, True), (15.0, False), (None, False)):
            with self.subTest(gateway_rtt_ms=rtt):
                harness = Harness()
                harness.feed("F" * 12, {**OUTAGE_TICK, "gateway_rtt_ms": rtt})
                self.assertEqual(bool(harness.opened), expect_fault)

    def test_requires_both_targets_to_fail_icmp_and_tcp(self) -> None:
        cases = {
            "tcp fallback succeeds": (ICMP_ONLY_DOWN, ICMP_ONLY_DOWN),
            "one target reachable": (DOWN, UP),
            "fallback not attempted": (ExternalProbe(None), ExternalProbe(None)),
        }
        for name, (primary, secondary) in cases.items():
            with self.subTest(name):
                harness = Harness()
                harness.feed("F" * 15, {**OUTAGE_TICK, "primary": primary, "secondary": secondary})
                self.assertEqual(harness.events, [])
                self.assertEqual(harness.engine.state, SystemState.HEALTHY)

    def test_three_of_five_never_opens_and_four_of_five_does(self) -> None:
        three = Harness()
        three.feed("FF.F." * 4, OUTAGE_TICK)
        self.assertEqual(three.opened, [])
        self.assertEqual(three.engine.state, SystemState.SUSPECT)

        four = Harness()
        four.feed("FFFF.", OUTAGE_TICK)
        self.assertEqual(four.opened, [])
        four.feed("F", OUTAGE_TICK)
        self.assertEqual(len(four.opened), 1)

    def test_minimum_duration_is_monotonic_not_sample_count(self) -> None:
        fast = Harness()
        for _ in range(10):
            fast.tick(advance=0.5, **OUTAGE_TICK)
        self.assertEqual(fast.opened, [])
        fast.tick(advance=0.5, **OUTAGE_TICK)
        self.assertEqual(len(fast.opened), 1)

        slow = Harness()
        for _ in range(3):
            slow.tick(advance=2.0, **OUTAGE_TICK)
        self.assertEqual(slow.opened, [])
        slow.tick(advance=2.0, **OUTAGE_TICK)
        self.assertEqual(len(slow.opened), 1)


class LocalWifiDropRuleTests(unittest.TestCase):
    def test_fires_after_five_seconds_and_not_one_sample_before(self) -> None:
        harness = Harness()
        harness.feed("FFFFF", LOCAL_WIFI_DROP_TICK)
        self.assertEqual(harness.opened, [])
        harness.feed("F", LOCAL_WIFI_DROP_TICK)
        self.assertEqual(opened_codes(harness), [FaultCode.LOCAL_WIFI_DROP])
        self.assertEqual(state_of(harness, FaultCode.ROUTER_HANG), SystemState.HEALTHY)

    def test_weak_signal_threshold_is_below_minus_85_dbm(self) -> None:
        for rssi, expect_fault in ((-86, True), (-85, False), (None, False)):
            with self.subTest(rssi_dbm=rssi):
                harness = Harness()
                harness.feed("F" * 8, {**LOCAL_WIFI_DROP_TICK, "wifi": wifi(True, rssi)})
                self.assertEqual(bool(harness.opened), expect_fault)

    def test_never_fires_without_wifi_data(self) -> None:
        harness = Harness()
        harness.feed("F" * 30, {**LOCAL_WIFI_DROP_TICK, "wifi": None})
        self.assertEqual(harness.events, [])
        self.assertEqual(harness.engine.state, SystemState.HEALTHY)

    def test_resolves_after_ten_gateway_replies(self) -> None:
        harness = Harness()
        harness.feed("FFFFFF", LOCAL_WIFI_DROP_TICK)
        harness.feed("." * 9, LOCAL_WIFI_DROP_TICK)
        self.assertEqual(harness.resolved, [])
        harness.feed(".", LOCAL_WIFI_DROP_TICK)
        self.assertEqual(len(harness.resolved), 1)


class RouterHangRuleTests(unittest.TestCase):
    def test_fires_after_five_seconds_and_not_one_sample_before(self) -> None:
        harness = Harness()
        harness.feed("FFFFF", ROUTER_HANG_TICK)
        self.assertEqual(harness.opened, [])
        harness.feed("F", ROUTER_HANG_TICK)
        self.assertEqual(opened_codes(harness), [FaultCode.ROUTER_HANG])
        self.assertEqual(state_of(harness, FaultCode.LOCAL_WIFI_DROP), SystemState.HEALTHY)

    def test_rssi_threshold_is_inclusive_at_minus_75_dbm(self) -> None:
        for rssi, expect_fault in ((-75, True), (-76, False), (None, False)):
            with self.subTest(rssi_dbm=rssi):
                harness = Harness()
                harness.feed("F" * 8, {**ROUTER_HANG_TICK, "wifi": wifi(True, rssi)})
                self.assertEqual(bool(harness.opened), expect_fault)

    def test_never_fires_without_wifi_or_arp_failure(self) -> None:
        cases = {
            "wifi data absent": {"wifi": None},
            "arp unavailable": {"arp_ok": None},
            "arp answered": {"arp_ok": True},
            "wifi disconnected": {"wifi": wifi(False, None)},
        }
        for name, override in cases.items():
            with self.subTest(name):
                harness = Harness()
                harness.feed("F" * 30, {**ROUTER_HANG_TICK, **override})
                self.assertNotIn(FaultCode.ROUTER_HANG, opened_codes(harness))
                self.assertEqual(state_of(harness, FaultCode.ROUTER_HANG), SystemState.HEALTHY)

    def test_gateway_outage_without_os_metrics_is_not_classified(self) -> None:
        harness = Harness()
        harness.feed("F" * 30, {"gateway_rtt_ms": None})
        self.assertEqual(harness.events, [])


class WifiCongestionRuleTests(unittest.TestCase):
    def test_fires_after_ten_seconds_and_not_one_sample_before(self) -> None:
        harness = Harness()
        harness.feed("F" * 10, WIFI_CONGESTION_TICK)
        self.assertEqual(harness.opened, [])
        harness.feed("F", WIFI_CONGESTION_TICK)
        self.assertEqual(opened_codes(harness), [FaultCode.WIFI_CONGESTION])

    def test_gateway_rtt_threshold_is_exclusive_at_100_ms(self) -> None:
        for rtt, expect_fault in ((100.1, True), (100.0, False)):
            with self.subTest(gateway_rtt_ms=rtt):
                harness = Harness()
                tick = {**WIFI_CONGESTION_TICK, "gateway_rtt_ms": rtt}
                harness.feed("F" * 15, tick)
                self.assertEqual(bool(harness.opened), expect_fault)

    def test_upstream_delta_must_stay_below_30_ms(self) -> None:
        for external_rtt, expect_fault in ((149.9, True), (150.0, False)):
            with self.subTest(external_rtt=external_rtt):
                harness = Harness()
                tick = {
                    **WIFI_CONGESTION_TICK,
                    "primary": external(external_rtt),
                    "secondary": external(external_rtt),
                }
                harness.feed("F" * 15, tick)
                self.assertEqual(bool(harness.opened), expect_fault)

    def test_five_of_ten_never_opens_and_six_of_ten_does(self) -> None:
        quiet = {**WIFI_CONGESTION_TICK, "gateway_rtt_ms": 90.0}
        harness = Harness()
        harness.feed("F.F.F.F.F.F", WIFI_CONGESTION_TICK, quiet)
        self.assertEqual(harness.opened, [])
        self.assertEqual(state_of(harness, FaultCode.WIFI_CONGESTION), SystemState.SUSPECT)
        harness.feed("F", WIFI_CONGESTION_TICK, quiet)
        self.assertEqual(opened_codes(harness), [FaultCode.WIFI_CONGESTION])

    def test_jitter_over_40_ms_counts_as_a_breach(self) -> None:
        for high, expect_fault in ((50.0, True), (45.0, False)):
            with self.subTest(high_rtt=high):
                harness = Harness()
                for index in range(16):
                    rtt = high if index % 2 else 5.0
                    harness.tick(
                        gateway_rtt_ms=rtt, primary=external(30.0), secondary=external(30.0)
                    )
                self.assertEqual(bool(harness.opened), expect_fault)

    def test_gateway_timeouts_and_missing_externals_are_not_congestion(self) -> None:
        for name, tick in {
            "gateway timeout": {**WIFI_CONGESTION_TICK, "gateway_rtt_ms": None},
            "externals down": {**WIFI_CONGESTION_TICK, "primary": DOWN, "secondary": DOWN},
        }.items():
            with self.subTest(name):
                harness = Harness()
                harness.feed("F" * 15, tick)
                self.assertNotIn(FaultCode.WIFI_CONGESTION, opened_codes(harness))

    def test_recovery_needs_ten_samples_below_40_ms(self) -> None:
        harness = Harness()
        harness.feed("F" * 11, WIFI_CONGESTION_TICK)
        for rtt in (90.0, 60.0):
            harness.tick(gateway_rtt_ms=rtt)
        for _ in range(12):
            harness.tick(gateway_rtt_ms=40.0)
        self.assertEqual(harness.resolved, [])
        self.assertEqual(state_of(harness, FaultCode.WIFI_CONGESTION), SystemState.ACTIVE_FAULT)
        for _ in range(9):
            harness.tick(gateway_rtt_ms=39.9)
        self.assertEqual(harness.resolved, [])
        harness.tick(gateway_rtt_ms=39.9)
        self.assertEqual(len(harness.resolved), 1)


class IspCongestionRuleTests(unittest.TestCase):
    def test_fires_after_ten_seconds_and_not_one_sample_before(self) -> None:
        harness = Harness()
        harness.feed("F" * 10, ISP_CONGESTION_TICK)
        self.assertEqual(harness.opened, [])
        harness.feed("F", ISP_CONGESTION_TICK)
        self.assertEqual(opened_codes(harness), [FaultCode.ISP_CONGESTION])

    def test_external_rtt_threshold_is_exclusive_at_150_ms(self) -> None:
        for rtt, expect_fault in ((150.1, True), (150.0, False)):
            with self.subTest(external_rtt=rtt):
                harness = Harness()
                tick = {**ISP_CONGESTION_TICK, "primary": external(rtt), "secondary": external(rtt)}
                harness.feed("F" * 15, tick)
                self.assertEqual(bool(harness.opened), expect_fault)

    def test_loss_on_one_target_and_latency_on_the_other_is_congestion(self) -> None:
        harness = Harness()
        harness.feed("F" * 11, {**ISP_CONGESTION_TICK, "primary": DOWN, "secondary": external(200.0)})
        self.assertEqual(opened_codes(harness), [FaultCode.ISP_CONGESTION])

    def test_requires_both_targets_degraded_and_a_healthy_gateway(self) -> None:
        cases = {
            "one target fine": {**ISP_CONGESTION_TICK, "secondary": UP},
            "gateway at 15 ms": {**ISP_CONGESTION_TICK, "gateway_rtt_ms": 15.0},
        }
        for name, tick in cases.items():
            with self.subTest(name):
                harness = Harness()
                harness.feed("F" * 15, tick)
                self.assertNotIn(FaultCode.ISP_CONGESTION, opened_codes(harness))

    def test_total_outage_is_classified_as_outage_not_congestion(self) -> None:
        harness = Harness()
        harness.feed("F" * 15, OUTAGE_TICK)
        self.assertEqual(opened_codes(harness), [FaultCode.ISP_OUTAGE])
        self.assertEqual(state_of(harness, FaultCode.ISP_CONGESTION), SystemState.HEALTHY)

    def test_five_of_ten_never_opens_and_six_of_ten_does(self) -> None:
        mild = {**ISP_CONGESTION_TICK, "primary": external(100.0), "secondary": external(100.0)}
        harness = Harness()
        harness.feed("F.F.F.F.F.F", ISP_CONGESTION_TICK, mild)
        self.assertEqual(harness.opened, [])
        harness.feed("F", ISP_CONGESTION_TICK, mild)
        self.assertEqual(opened_codes(harness), [FaultCode.ISP_CONGESTION])

    def test_recovery_needs_ten_samples_below_80_ms(self) -> None:
        harness = Harness()
        harness.feed("F" * 11, ISP_CONGESTION_TICK)
        for _ in range(12):
            harness.tick(primary=external(80.0), secondary=external(80.0))
        self.assertEqual(harness.resolved, [])
        for _ in range(9):
            harness.tick(primary=external(79.9), secondary=external(79.9))
        self.assertEqual(harness.resolved, [])
        harness.tick(primary=external(79.9), secondary=external(79.9))
        self.assertEqual(len(harness.resolved), 1)


class DnsFailureRuleTests(unittest.TestCase):
    def test_icmp_reachability_does_not_prove_tcp_control_is_healthy(self) -> None:
        harness = Harness()
        for _ in range(3):
            dns_round(
                harness, system_ok=False,
                primary=ExternalProbe(20.0), secondary=ExternalProbe(20.0),
            )
        self.assertNotIn(FaultCode.DNS_FAILURE, opened_codes(harness))

    def test_fires_on_second_failed_probe_after_ten_seconds_not_before(self) -> None:
        harness = Harness()
        dns_round(harness, system_ok=False)
        self.assertEqual(harness.engine.state, SystemState.SUSPECT)
        dns_round(harness, system_ok=False)
        self.assertEqual(harness.opened, [])
        self.assertEqual(state_of(harness, FaultCode.DNS_FAILURE), SystemState.SUSPECT)
        harness.tick(dns=dns(system_ok=False))
        self.assertEqual(opened_codes(harness), [FaultCode.DNS_FAILURE])
        self.assertEqual(harness.opened[0].start_time, harness.tick_times[0])

    def test_resolves_after_two_consecutive_system_dns_successes(self) -> None:
        harness = Harness()
        for _ in range(3):
            dns_round(harness, system_ok=False)
        dns_round(harness, system_ok=True)
        self.assertEqual(harness.resolved, [])
        self.assertEqual(harness.engine.state, SystemState.RECOVERING)
        harness.tick(dns=dns(system_ok=True))
        self.assertEqual(len(harness.resolved), 1)
        resolved = harness.resolved[0]
        self.assertEqual(resolved.end_time, harness.tick_times[15])
        self.assertEqual((resolved.duration_ms, resolved.duration_sec), (15000, 15))
        self.assertEqual(harness.engine.state, SystemState.HEALTHY)

    def test_failure_during_recovery_resets_the_two_sample_window(self) -> None:
        harness = Harness()
        for _ in range(3):
            dns_round(harness, system_ok=False)
        dns_round(harness, system_ok=True)
        dns_round(harness, system_ok=False)
        self.assertEqual(state_of(harness, FaultCode.DNS_FAILURE), SystemState.ACTIVE_FAULT)
        dns_round(harness, system_ok=True)
        self.assertEqual(harness.resolved, [])
        harness.tick(dns=dns(system_ok=True))
        self.assertEqual(len(harness.opened), 1)
        self.assertEqual(len(harness.resolved), 1)

    def test_single_failure_is_a_transient_anomaly(self) -> None:
        harness = Harness()
        dns_round(harness, system_ok=False)
        harness.tick(dns=dns(system_ok=True))
        self.assertEqual(harness.opened, [])
        self.assertEqual(harness.transients, [TransientAnomaly(FaultCode.DNS_FAILURE, harness.tick_times[0])])

    def test_requires_doh_transport_and_gateway_to_be_healthy(self) -> None:
        cases = {
            "doh also failing": {"dns": dns(False, False)},
            "external down": {"dns": dns(False), "primary": DOWN, "secondary": DOWN},
            "gateway slow": {"dns": dns(False), "gateway_rtt_ms": 15.0},
        }
        for name, fields in cases.items():
            with self.subTest(name):
                harness = Harness()
                for _ in range(5):
                    harness.tick(**fields)
                    for _ in range(4):
                        harness.tick(**{key: value for key, value in fields.items() if key != "dns"})
                self.assertNotIn(FaultCode.DNS_FAILURE, opened_codes(harness))

    def test_ticks_without_a_dns_block_are_not_samples(self) -> None:
        harness = Harness()
        harness.feed("." * 30, OUTAGE_TICK, {})
        self.assertEqual(state_of(harness, FaultCode.DNS_FAILURE), SystemState.HEALTHY)


class TransientAnomalyTests(unittest.TestCase):
    def test_five_second_rules_lapse_after_two_quiet_samples(self) -> None:
        harness = Harness()
        harness.feed("FFF.", OUTAGE_TICK)
        self.assertEqual(harness.transients, [])
        harness.feed(".", OUTAGE_TICK)
        self.assertEqual(harness.transients, [TransientAnomaly(FaultCode.ISP_OUTAGE, harness.tick_times[0])])
        self.assertEqual(harness.opened, [])

    def test_ten_second_rules_lapse_after_five_quiet_samples(self) -> None:
        harness = Harness()
        harness.feed("FFFF" + "." * 4, ISP_CONGESTION_TICK)
        self.assertEqual(harness.transients, [])
        harness.feed(".", ISP_CONGESTION_TICK)
        self.assertEqual(
            harness.transients, [TransientAnomaly(FaultCode.ISP_CONGESTION, harness.tick_times[0])]
        )

    def test_a_new_episode_does_not_inherit_old_breaches(self) -> None:
        harness = Harness()
        harness.feed("FF..", OUTAGE_TICK)
        harness.feed("FF", OUTAGE_TICK)
        self.assertEqual(harness.engine.state, SystemState.SUSPECT)
        harness.feed("..", OUTAGE_TICK)
        self.assertEqual(len(harness.transients), 2)
        self.assertEqual(harness.opened, [])

    def test_transient_is_distinct_from_persisted_events(self) -> None:
        harness = Harness()
        harness.feed("FF..", OUTAGE_TICK)
        self.assertEqual([type(event) for event in harness.events], [TransientAnomaly])
        self.assertNotIsInstance(harness.events[0], (FaultOpened, FaultResolved))


class RecoveryTests(unittest.TestCase):
    def open_outage(self) -> Harness:
        harness = Harness()
        harness.feed("FFFFFF", OUTAGE_TICK)
        self.assertEqual(len(harness.opened), 1)
        return harness

    def test_breach_during_recovery_resets_window_without_second_event(self) -> None:
        harness = self.open_outage()
        harness.feed("." * 9, OUTAGE_TICK)
        self.assertEqual(state_of(harness, FaultCode.ISP_OUTAGE), SystemState.RECOVERING)
        harness.feed("F", OUTAGE_TICK)
        self.assertEqual(state_of(harness, FaultCode.ISP_OUTAGE), SystemState.ACTIVE_FAULT)
        harness.feed("." * 9, OUTAGE_TICK)
        self.assertEqual(harness.resolved, [])
        harness.feed(".", OUTAGE_TICK)
        self.assertEqual(len(harness.opened), 1)
        self.assertEqual(len(harness.resolved), 1)
        resolved = harness.resolved[0]
        self.assertEqual(resolved.end_time, harness.tick_times[16])
        self.assertEqual(resolved.duration_ms, 16000)

    def test_neutral_sample_also_resets_the_recovery_window(self) -> None:
        harness = self.open_outage()
        harness.feed("." * 9, OUTAGE_TICK)
        harness.tick(gateway_rtt_ms=None, primary=DOWN, secondary=DOWN)
        self.assertEqual(state_of(harness, FaultCode.ISP_OUTAGE), SystemState.ACTIVE_FAULT)
        harness.feed("." * 9, OUTAGE_TICK)
        self.assertEqual(harness.resolved, [])
        harness.feed(".", OUTAGE_TICK)
        self.assertEqual(len(harness.resolved), 1)

    def test_single_healthy_sample_inside_active_fault_does_not_resolve(self) -> None:
        harness = self.open_outage()
        for _ in range(5):
            harness.feed(".F", OUTAGE_TICK)
        self.assertEqual(harness.resolved, [])
        self.assertEqual(len(harness.opened), 1)

    def test_machine_can_open_a_new_fault_after_resolution(self) -> None:
        harness = self.open_outage()
        harness.feed("." * 10, OUTAGE_TICK)
        harness.feed("FFFFFF", OUTAGE_TICK)
        self.assertEqual(len(harness.opened), 2)
        self.assertEqual(harness.opened[1].start_time, harness.tick_times[16])

    def test_duration_sec_rounds_half_up_from_monotonic_milliseconds(self) -> None:
        for seconds, duration_ms, duration_sec in (
            (6.0, 6000, 6),
            (7.4, 7400, 7),
            (7.5, 7500, 8),
            (7.6, 7600, 8),
            (10.5, 10500, 11),
        ):
            with self.subTest(seconds=seconds):
                harness = Harness()
                harness.feed("FFFFF", OUTAGE_TICK)
                harness.tick(advance=seconds - 5.0, **OUTAGE_TICK)
                harness.feed("." * 10, OUTAGE_TICK)
                resolved = harness.resolved[0]
                self.assertEqual((resolved.duration_ms, resolved.duration_sec), (duration_ms, duration_sec))
                self.assertIsInstance(resolved.duration_ms, int)
                self.assertIsInstance(resolved.duration_sec, int)

    def test_end_time_is_first_healthy_sample_of_the_recovery_run(self) -> None:
        harness = self.open_outage()
        harness.feed("." * 10, OUTAGE_TICK)
        resolved = harness.resolved[0]
        self.assertEqual(resolved.start_time, harness.tick_times[0])
        self.assertEqual(resolved.end_time, harness.tick_times[6])
        self.assertLess(resolved.end_time, harness.tick_times[15])


class OverlapTests(unittest.TestCase):
    def test_faults_are_tracked_independently(self) -> None:
        harness = Harness()
        for _ in range(3):
            dns_round(harness, system_ok=False, **ISP_CONGESTION_TICK)
        self.assertEqual(
            set(opened_codes(harness)), {FaultCode.ISP_CONGESTION, FaultCode.DNS_FAILURE}
        )
        self.assertEqual(len(harness.opened), 2)
        self.assertEqual(harness.engine.state, SystemState.ACTIVE_FAULT)

        dns_round(harness, system_ok=True, **ISP_CONGESTION_TICK)
        states = harness.engine.fault_states
        self.assertEqual(states[FaultCode.DNS_FAILURE], SystemState.RECOVERING)
        self.assertEqual(states[FaultCode.ISP_CONGESTION], SystemState.ACTIVE_FAULT)
        self.assertEqual(harness.engine.state, SystemState.ACTIVE_FAULT)

        harness.tick(dns=dns(system_ok=True), **ISP_CONGESTION_TICK)
        self.assertEqual([event.fault_code for event in harness.resolved], [FaultCode.DNS_FAILURE])
        states = harness.engine.fault_states
        self.assertEqual(states[FaultCode.DNS_FAILURE], SystemState.HEALTHY)
        self.assertEqual(states[FaultCode.ISP_CONGESTION], SystemState.ACTIVE_FAULT)
        self.assertEqual(len(harness.opened), 2)

    def test_overall_state_is_the_most_severe_machine_state(self) -> None:
        harness = Harness()
        self.assertEqual(harness.engine.state, SystemState.HEALTHY)
        dns_round(harness, system_ok=False)
        self.assertEqual(harness.engine.state, SystemState.SUSPECT)
        for _ in range(2):
            dns_round(harness, system_ok=False)
        harness.tick(dns=dns(system_ok=False))
        self.assertEqual(harness.engine.state, SystemState.ACTIVE_FAULT)
        dns_round(harness, system_ok=True)
        self.assertEqual(harness.engine.state, SystemState.RECOVERING)
        harness.tick(dns=dns(system_ok=True))
        self.assertEqual(harness.engine.state, SystemState.HEALTHY)


class ConfidenceTierTests(unittest.TestCase):
    def opened_after(self, bad: dict[str, object], ticks: int) -> FaultOpened:
        harness = Harness()
        harness.feed("F" * ticks, bad)
        self.assertEqual(len(harness.opened), 1)
        return harness.opened[0]

    def signal_codes(self, opened: FaultOpened) -> list[str]:
        return [signal["code"] for signal in opened.evidence["signals"]]

    def test_high_tier_rules_have_three_corroborating_signals(self) -> None:
        cases = (
            (
                FaultCode.LOCAL_WIFI_DROP,
                LOCAL_WIFI_DROP_TICK,
                ["GATEWAY_TIMEOUT", "EXT_ICMP_TIMEOUT", "WIFI_DISCONNECTED_OR_WEAK"],
            ),
            (
                FaultCode.ROUTER_HANG,
                ROUTER_HANG_TICK,
                ["WIFI_CONNECTED", "ARP_STALE", "GATEWAY_TIMEOUT"],
            ),
            (
                FaultCode.ISP_OUTAGE,
                OUTAGE_TICK,
                ["GATEWAY_OK", "EXT_ICMP_TIMEOUT", "EXT_TCP443_TIMEOUT"],
            ),
        )
        for code, tick, signals in cases:
            with self.subTest(code):
                opened = self.opened_after(tick, 6)
                self.assertEqual(opened.fault_code, code)
                self.assertEqual(opened.confidence, ConfidenceLevel.HIGH)
                self.assertEqual(self.signal_codes(opened), signals)
                validate_evidence(opened.evidence)

    def test_medium_tier_rules_have_two_corroborating_signals(self) -> None:
        cases = (
            (
                FaultCode.WIFI_CONGESTION,
                WIFI_CONGESTION_TICK,
                ["GATEWAY_HIGH_RTT", "UPSTREAM_DELTA_FLAT"],
            ),
            (
                FaultCode.ISP_CONGESTION,
                ISP_CONGESTION_TICK,
                ["GATEWAY_OK", "EXT_HIGH_RTT_OR_LOSS"],
            ),
        )
        for code, tick, signals in cases:
            with self.subTest(code):
                opened = self.opened_after(tick, 11)
                self.assertEqual(opened.fault_code, code)
                self.assertEqual(opened.confidence, ConfidenceLevel.MEDIUM)
                self.assertEqual(self.signal_codes(opened), signals)
                validate_evidence(opened.evidence)

    def test_dns_failure_is_high_with_three_signals(self) -> None:
        harness = Harness()
        for _ in range(2):
            dns_round(harness, system_ok=False)
        harness.tick(dns=dns(system_ok=False))
        opened = harness.opened[0]
        self.assertEqual(opened.confidence, ConfidenceLevel.HIGH)
        self.assertEqual(self.signal_codes(opened), ["TRANSPORT_OK", "SYS_DNS_FAIL", "DOH_CONTROL_OK"])
        validate_evidence(opened.evidence)

    def test_wifi_drop_with_reachable_externals_is_only_medium(self) -> None:
        opened = self.opened_after({**LOCAL_WIFI_DROP_TICK, "primary": UP, "secondary": UP}, 6)
        self.assertEqual(opened.confidence, ConfidenceLevel.MEDIUM)
        self.assertNotIn("EXT_ICMP_TIMEOUT", self.signal_codes(opened))

    def test_summary_reports_elapsed_seconds(self) -> None:
        opened = self.opened_after(OUTAGE_TICK, 6)
        self.assertTrue(opened.summary.endswith("for 5s."), opened.summary)


class EvidenceTests(unittest.TestCase):
    def valid(self) -> dict:
        return build_evidence([Signal(SignalCode.GATEWAY_OK, 3.14159, 15.0, "ms")])

    def test_build_rounds_to_one_decimal_and_validates(self) -> None:
        evidence = build_evidence(
            [Signal(SignalCode.EXT_ICMP_TIMEOUT, 83.333, 80.04, "loss_pct")]
        )
        self.assertEqual(
            evidence["signals"],
            [{"code": "EXT_ICMP_TIMEOUT", "observed_value": 83.3, "threshold": 80.0, "unit": "loss_pct"}],
        )
        self.assertEqual(evidence["schema_version"], 1)

    def test_valid_evidence_is_accepted(self) -> None:
        validate_evidence(self.valid())
        validate_evidence(
            {
                "schema_version": 1,
                "signals": [{"code": "ARP_STALE", "observed_value": 1, "threshold": 0, "unit": "pct"}],
            }
        )

    def test_invalid_evidence_is_rejected(self) -> None:
        def mutate(change) -> dict:
            evidence = self.valid()
            change(evidence)
            return evidence

        cases = {
            "not a dict": [],
            "wrong version": mutate(lambda e: e.update(schema_version=2)),
            "bool version": mutate(lambda e: e.update(schema_version=True)),
            "string version": mutate(lambda e: e.update(schema_version="1")),
            "missing version": mutate(lambda e: e.pop("schema_version")),
            "missing signals": mutate(lambda e: e.pop("signals")),
            "extra top-level key": mutate(lambda e: e.update(extra=1)),
            "signals not a list": mutate(lambda e: e.update(signals={})),
            "empty signals": mutate(lambda e: e.update(signals=[])),
            "unknown code": mutate(lambda e: e["signals"][0].update(code="NOPE")),
            "unhashable code": mutate(lambda e: e["signals"][0].update(code=[])),
            "missing key": mutate(lambda e: e["signals"][0].pop("unit")),
            "extra signal key": mutate(lambda e: e["signals"][0].update(extra=1)),
            "string value": mutate(lambda e: e["signals"][0].update(observed_value="3.1")),
            "bool value": mutate(lambda e: e["signals"][0].update(threshold=True)),
            "nan value": mutate(lambda e: e["signals"][0].update(observed_value=math.nan)),
            "empty unit": mutate(lambda e: e["signals"][0].update(unit="")),
            "signal not a dict": mutate(lambda e: e.update(signals=["GATEWAY_OK"])),
        }
        for name, evidence in cases.items():
            with self.subTest(name), self.assertRaises(EvidenceError):
                validate_evidence(evidence)

    def test_confidence_tiers_follow_signal_count(self) -> None:
        self.assertEqual(confidence_for(1), ConfidenceLevel.LOW)
        self.assertEqual(confidence_for(2), ConfidenceLevel.MEDIUM)
        self.assertEqual(confidence_for(3), ConfidenceLevel.HIGH)
        with self.assertRaises(ValueError):
            confidence_for(0)


class ClockSafetyTests(unittest.TestCase):
    def run_episode(self, step_seconds: float, step_before_index: int) -> tuple[Harness, list[int]]:
        harness = Harness()
        event_indexes: list[int] = []
        for index, symbol in enumerate("FFFFFF" + "." * 10):
            if index == step_before_index:
                harness.clock.step_wall(step_seconds)
            if harness.tick(**(OUTAGE_TICK if symbol == "F" else {})):
                event_indexes.append(index)
        return harness, event_indexes

    def test_wall_clock_steps_do_not_change_duration_or_debounce(self) -> None:
        for step in (300.0, -300.0):
            for when in (2, 8, 12):
                with self.subTest(step=step, before_tick=when):
                    harness, event_indexes = self.run_episode(step, when)
                    self.assertEqual(event_indexes, [5, 15])
                    resolved = harness.resolved[0]
                    self.assertEqual((resolved.duration_ms, resolved.duration_sec), (6000, 6))

    def test_utc_timestamps_stay_true_even_when_they_run_backwards(self) -> None:
        harness, _ = self.run_episode(-300.0, 3)
        resolved = harness.resolved[0]
        self.assertEqual(resolved.start_time, harness.tick_times[0])
        self.assertEqual(resolved.end_time, harness.tick_times[6])
        self.assertLess(resolved.end_time, resolved.start_time)
        self.assertEqual(resolved.duration_ms, 6000)

    def test_monotonic_regression_raises_and_emits_nothing(self) -> None:
        harness = Harness()
        harness.feed("FFFFF", OUTAGE_TICK)
        harness.clock.mono -= 10.0
        with self.assertRaises(MonotonicRegressionError):
            harness.tick(**OUTAGE_TICK)
        self.assertEqual(harness.events, [])
        self.assertEqual(harness.engine.state, SystemState.SUSPECT)

    def test_regression_cannot_produce_a_fabricated_resolution(self) -> None:
        critical: list[bool] = []
        harness = Harness(DiagnosticEngine(on_critical=lambda: critical.append(True)))
        harness.feed("FFFFFF", OUTAGE_TICK)
        harness.feed("." * 9, OUTAGE_TICK)
        harness.clock.mono -= 30.0
        for _ in range(2):
            with self.assertRaises(MonotonicRegressionError):
                harness.tick()
        self.assertEqual(harness.resolved, [])
        self.assertEqual(harness.engine.state, SystemState.RECOVERING)
        self.assertEqual(critical, [True])

        harness.clock.mono += 31.0
        with self.assertRaises(MonotonicRegressionError):
            harness.tick()
        self.assertEqual(harness.resolved, [])

    def test_backward_wall_clock_step_warns_without_changing_event_timing(self) -> None:
        with self.assertLogs("netpulse.core.clock", "WARNING") as logs:
            harness, indexes = self.run_episode(-300.0, 3)
        self.assertEqual(len(logs.records), 1)
        self.assertEqual(logs.records[0].event, "wall_clock_regression")
        self.assertEqual(indexes, [5, 15])
        self.assertEqual(harness.resolved[0].duration_ms, 6000)

    def test_long_gap_resets_suspect_episode(self) -> None:
        harness = Harness()
        harness.feed("FFF", OUTAGE_TICK)
        harness.clock.advance(8 * 3600)
        harness.tick(**OUTAGE_TICK)
        self.assertEqual(harness.opened, [])
        self.assertEqual(len(harness.transients), 1)
        self.assertEqual(harness.engine.state, SystemState.SUSPECT)

    def test_gap_resets_recovery_run(self) -> None:
        harness = Harness()
        harness.feed("FFFFFF", OUTAGE_TICK)
        harness.feed("." * 9, OUTAGE_TICK)
        harness.clock.advance(60)
        harness.tick()
        self.assertEqual(harness.resolved, [])
        self.assertEqual(harness.engine.state, SystemState.RECOVERING)

    def test_wifi_recovery_starts_with_first_low_rtt_after_a_spike(self) -> None:
        harness = Harness()
        harness.feed("F" * 11, WIFI_CONGESTION_TICK)
        harness.feed("." * 10, WIFI_CONGESTION_TICK)
        resolved = [
            event for event in harness.resolved
            if event.fault_code == FaultCode.WIFI_CONGESTION
        ]
        self.assertEqual(len(resolved), 1)
        self.assertEqual(resolved[0].duration_ms, 11000)


if __name__ == "__main__":
    unittest.main()
