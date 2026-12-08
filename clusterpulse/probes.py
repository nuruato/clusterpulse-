"""Network and host OS diagnostic probes for ClusterPulse."""

from __future__ import annotations

import json
import socket
import time
import urllib.error
import urllib.request
from typing import Any

import psutil


def measure_tcp_handshake(host: str, port: int, timeout: float = 1.5) -> dict[str, Any]:
    """Measure TCP 3-way handshake latency using a non-HTTP raw socket connect."""
    t0 = time.perf_counter()
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(timeout)
    try:
        sock.connect((host, port))
        rtt_ms = (time.perf_counter() - t0) * 1000.0
        return {"reachable": True, "rtt_ms": round(rtt_ms, 2), "error": None}
    except OSError as exc:
        rtt_ms = (time.perf_counter() - t0) * 1000.0
        return {"reachable": False, "rtt_ms": round(rtt_ms, 2), "error": str(exc)}
    finally:
        sock.close()


_DIRECT_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def measure_http_json(
    url: str, method: str = "GET", payload: dict[str, Any] | None = None, timeout: float = 2.0
) -> dict[str, Any]:
    """Send an HTTP request to a node endpoint and measure response time."""
    data_bytes = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Content-Type": "application/json"} if payload is not None else {}
    req = urllib.request.Request(url, data=data_bytes, headers=headers, method=method)
    t0 = time.perf_counter()
    try:
        with _DIRECT_OPENER.open(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            latency_ms = (time.perf_counter() - t0) * 1000.0
            parsed = json.loads(raw) if raw else {}
            return {
                "ok": True,
                "status_code": resp.status,
                "latency_ms": round(latency_ms, 2),
                "data": parsed,
                "error": None,
            }
    except (urllib.error.URLError, urllib.error.HTTPError, TimeoutError, OSError, json.JSONDecodeError) as exc:
        latency_ms = (time.perf_counter() - t0) * 1000.0
        return {
            "ok": False,
            "status_code": getattr(exc, "code", None),
            "latency_ms": round(latency_ms, 2),
            "data": None,
            "error": str(exc),
        }


def measure_dns_lookup(hostname: str = "localhost") -> dict[str, Any]:
    """Measure local DNS / resolver latency via getaddrinfo."""
    t0 = time.perf_counter()
    try:
        infos = socket.getaddrinfo(hostname, None)
        latency_ms = (time.perf_counter() - t0) * 1000.0
        ips = sorted({item[4][0] for item in infos if item[4]})
        return {"ok": True, "hostname": hostname, "ips": ips, "latency_ms": round(latency_ms, 2)}
    except OSError as exc:
        latency_ms = (time.perf_counter() - t0) * 1000.0
        return {"ok": False, "hostname": hostname, "ips": [], "latency_ms": round(latency_ms, 2), "error": str(exc)}


def collect_host_network_summary() -> dict[str, Any]:
    """Collect host NIC packet/error counters and listening TCP socket counts."""
    io_counters = psutil.net_io_counters(pernic=False)
    listening_ports: list[int] = []
    established_count = 0
    try:
        for conn in psutil.net_connections(kind="tcp"):
            if conn.status == "LISTEN" and conn.laddr:
                listening_ports.append(conn.laddr.port)
            elif conn.status == "ESTABLISHED":
                established_count += 1
    except (psutil.AccessDenied, OSError):
        pass

    return {
        "bytes_sent": getattr(io_counters, "bytes_sent", 0),
        "bytes_recv": getattr(io_counters, "bytes_recv", 0),
        "packets_sent": getattr(io_counters, "packets_sent", 0),
        "packets_recv": getattr(io_counters, "packets_recv", 0),
        "errin": getattr(io_counters, "errin", 0),
        "errout": getattr(io_counters, "errout", 0),
        "dropin": getattr(io_counters, "dropin", 0),
        "dropout": getattr(io_counters, "dropout", 0),
        "established_tcp_connections": established_count,
        "sample_listening_ports": sorted(set(listening_ports))[:20],
    }
