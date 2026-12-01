"""Unprivileged IPv4 echo probes and default-gateway discovery."""

from __future__ import annotations

import asyncio
import ctypes
import ipaddress
import os
import socket
import struct
import subprocess
import sys
import time
from pathlib import Path


def _checksum(data: bytes) -> int:
    if len(data) % 2:
        data += b"\0"
    total = sum(struct.unpack(f"!{len(data) // 2}H", data))
    total = (total & 0xFFFF) + (total >> 16)
    total = (total & 0xFFFF) + (total >> 16)
    return (~total) & 0xFFFF


class DatagramIcmpDriver:
    """Use the operating system's unprivileged ICMP datagram socket."""

    def __init__(self) -> None:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_ICMP):
            pass

    async def ping(self, host: str, timeout_s: float) -> float | None:
        return await asyncio.to_thread(self._ping, host, timeout_s)

    @staticmethod
    def _ping(host: str, timeout_s: float) -> float | None:
        address = str(ipaddress.IPv4Address(host))
        nonce = os.urandom(16)
        header = struct.pack("!BBHHH", 8, 0, 0, 0, 1)
        packet = struct.pack("!BBHHH", 8, 0, _checksum(header + nonce), 0, 1) + nonce
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_ICMP) as sock:
            started = time.monotonic()
            deadline = started + timeout_s
            sock.sendto(packet, (address, 0))
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return None
                sock.settimeout(remaining)
                try:
                    reply, peer = sock.recvfrom(65535)
                except socket.timeout:
                    return None
                if peer[0] != address:
                    continue
                offset = (reply[0] & 15) * 4 if reply and reply[0] >> 4 == 4 else 0
                if len(reply) >= offset + 8 and reply[offset] == 0 and reply[offset + 8:] == nonce:
                    return (time.monotonic() - started) * 1000


class _IpOptionInformation(ctypes.Structure):
    _fields_ = [
        ("ttl", ctypes.c_ubyte),
        ("tos", ctypes.c_ubyte),
        ("flags", ctypes.c_ubyte),
        ("options_size", ctypes.c_ubyte),
        ("options_data", ctypes.c_void_p),
    ]


class _IcmpEchoReply(ctypes.Structure):
    _fields_ = [
        ("address", ctypes.c_uint32),
        ("status", ctypes.c_uint32),
        ("round_trip_time", ctypes.c_uint32),
        ("data_size", ctypes.c_uint16),
        ("reserved", ctypes.c_uint16),
        ("data", ctypes.c_void_p),
        ("options", _IpOptionInformation),
    ]


class WindowsIcmpDriver:
    """Use IcmpSendEcho, which does not require an elevated raw socket."""

    def __init__(self) -> None:
        if sys.platform != "win32":
            raise OSError("Windows ICMP API is unavailable")
        self._api = ctypes.WinDLL("iphlpapi", use_last_error=True)
        self._api.IcmpCreateFile.restype = ctypes.c_void_p
        self._api.IcmpCloseHandle.argtypes = [ctypes.c_void_p]
        self._api.IcmpSendEcho.argtypes = [
            ctypes.c_void_p, ctypes.c_uint32, ctypes.c_void_p, ctypes.c_uint16,
            ctypes.c_void_p, ctypes.c_void_p, ctypes.c_uint32, ctypes.c_uint32,
        ]
        self._api.IcmpSendEcho.restype = ctypes.c_uint32
        handle = self._open()
        self._api.IcmpCloseHandle(handle)

    def _open(self) -> int:
        handle = self._api.IcmpCreateFile()
        if handle == ctypes.c_void_p(-1).value:
            raise ctypes.WinError(ctypes.get_last_error())
        return handle

    async def ping(self, host: str, timeout_s: float) -> float | None:
        return await asyncio.to_thread(self._ping, host, timeout_s)

    def _ping(self, host: str, timeout_s: float) -> float | None:
        target = struct.unpack("=I", ipaddress.IPv4Address(host).packed)[0]
        payload = ctypes.create_string_buffer(os.urandom(16))
        reply = ctypes.create_string_buffer(ctypes.sizeof(_IcmpEchoReply) + 32)
        handle = self._open()
        try:
            count = self._api.IcmpSendEcho(
                handle, target, payload, 16, None, reply, len(reply), max(1, int(timeout_s * 1000))
            )
            if not count:
                error = ctypes.get_last_error()
                if error in (11002, 11003, 11004, 11005, 11010):
                    return None
                raise ctypes.WinError(error)
            result = _IcmpEchoReply.from_buffer(reply)
            return float(result.round_trip_time) if result.status == 0 else None
        finally:
            self._api.IcmpCloseHandle(handle)


class _ForwardRow(ctypes.Structure):
    _fields_ = [(name, ctypes.c_uint32) for name in (
        "destination", "mask", "policy", "next_hop", "interface", "route_type",
        "protocol", "age", "next_hop_as", "metric1", "metric2", "metric3", "metric4", "metric5",
    )]


def _windows_gateway() -> str | None:
    api = ctypes.WinDLL("iphlpapi", use_last_error=True)
    api.GetBestRoute.argtypes = [ctypes.c_uint32, ctypes.c_uint32, ctypes.POINTER(_ForwardRow)]
    api.GetBestRoute.restype = ctypes.c_uint32
    route = _ForwardRow()
    destination = struct.unpack("=I", ipaddress.IPv4Address("1.1.1.1").packed)[0]
    status = api.GetBestRoute(destination, 0, ctypes.byref(route))
    if status:
        raise ctypes.WinError(status)
    gateway = ipaddress.IPv4Address(struct.pack("=I", route.next_hop))
    return None if gateway.is_unspecified else str(gateway)


def _linux_gateway(path: Path = Path("/proc/net/route")) -> str | None:
    candidates: list[tuple[int, str]] = []
    for line in path.read_text(encoding="ascii").splitlines()[1:]:
        fields = line.split()
        if len(fields) < 8:
            raise ValueError("invalid kernel route table")
        if fields[1] == "00000000" and int(fields[3], 16) & 3 == 3:
            gateway = ipaddress.IPv4Address(struct.pack("<I", int(fields[2], 16)))
            if not gateway.is_unspecified:
                candidates.append((int(fields[6]), str(gateway)))
    return min(candidates)[1] if candidates else None


def _macos_gateway() -> str | None:
    result = subprocess.run(
        ["/sbin/route", "-n", "get", "default"],
        capture_output=True, text=True, timeout=2, check=True,
        env={**os.environ, "LC_ALL": "C"},
    )
    for line in result.stdout.splitlines():
        key, separator, value = line.partition(":")
        if separator and key.strip() == "gateway":
            return str(ipaddress.IPv4Address(value.strip()))
    return None


def default_gateway() -> str | None:
    if sys.platform == "win32":
        return _windows_gateway()
    if sys.platform.startswith("linux"):
        return _linux_gateway()
    if sys.platform == "darwin":
        return _macos_gateway()
    raise OSError("gateway discovery is unsupported on this platform")
