import socket
import struct
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from netpulse.diagnostics.network import DatagramIcmpDriver, _checksum, _linux_gateway


class GatewayDiscoveryTests(unittest.TestCase):
    def test_linux_selects_lowest_metric_up_gateway(self):
        routes = (
            "Iface Destination Gateway Flags RefCnt Use Metric Mask MTU Window IRTT\n"
            "eth0 00000000 0101A8C0 0003 0 0 100 00000000 0 0 0\n"
            "eth1 00000000 0100000A 0003 0 0 20 00000000 0 0 0\n"
            "eth2 00000000 0200000A 0002 0 0 1 00000000 0 0 0\n"
        )
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "route"
            path.write_text(routes, encoding="ascii")
            self.assertEqual(_linux_gateway(path), "10.0.0.1")

    def test_linux_no_gateway_and_invalid_route(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "route"
            path.write_text("header\n", encoding="ascii")
            self.assertIsNone(_linux_gateway(path))
            path.write_text("header\nbad line\n", encoding="ascii")
            with self.assertRaises(ValueError):
                _linux_gateway(path)


class DatagramProbeTests(unittest.TestCase):
    def test_echo_matches_target_and_random_payload(self):
        nonce = b"x" * 16

        class FakeSocket:
            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def sendto(self, packet, destination):
                self.packet = packet
                self.destination = destination

            def settimeout(self, _timeout):
                pass

            def recvfrom(self, _size):
                return struct.pack("!BBHHH", 0, 0, 0, 1, 1) + nonce, ("192.0.2.1", 0)

        fake = FakeSocket()
        with mock.patch("netpulse.diagnostics.network.socket.socket", return_value=fake):
            with mock.patch("netpulse.diagnostics.network.os.urandom", return_value=nonce):
                result = DatagramIcmpDriver._ping("192.0.2.1", 0.8)
        self.assertIsNotNone(result)
        self.assertGreaterEqual(result, 0)
        self.assertEqual(fake.destination, ("192.0.2.1", 0))
        self.assertEqual(_checksum(fake.packet), 0)

    def test_timeout_returns_none(self):
        fake = mock.MagicMock()
        fake.__enter__.return_value = fake
        fake.recvfrom.side_effect = socket.timeout
        with mock.patch("netpulse.diagnostics.network.socket.socket", return_value=fake):
            self.assertIsNone(DatagramIcmpDriver._ping("192.0.2.1", 0.8))

