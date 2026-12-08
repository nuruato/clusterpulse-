"""Independent worker node daemon exposing health, OS telemetry, RF storage, and fault injection."""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import signal
import sys
import threading
import time
from datetime import datetime, timezone
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

import psutil


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def sha256_hex(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


class NodeState:
    """Thread-safe runtime state for a simulated cluster node."""

    def __init__(self, node_id: str, host: str, port: int, data_dir: Path) -> None:
        self.node_id = node_id
        self.host = host
        self.port = port
        self.started_at = time.monotonic()
        self.data_dir = data_dir / node_id
        self.blocks_dir = self.data_dir / "blocks"
        self.blocks_dir.mkdir(parents=True, exist_ok=True)
        self.log_path = self.data_dir / "node.log"

        self._lock = threading.Lock()
        self._cpu_stop_event = threading.Event()
        self._cpu_threads: list[threading.Thread] = []
        self.faults: dict[str, Any] = {
            "cpu_spike": False,
            "network_delay_ms": 0,
            "disk_slow_ms": 0.0,
        }

        self.logger = self._init_logger()
        self.process = psutil.Process(os.getpid())
        # Prime psutil cpu_percent counters
        self.process.cpu_percent(interval=None)
        psutil.cpu_percent(interval=None)
        self.logger.info("Node %s initialized on %s:%s (PID %s)", node_id, host, port, os.getpid())

    def _init_logger(self) -> logging.Logger:
        logger = logging.getLogger(f"clusterpulse.node.{self.node_id}.{self.port}")
        logger.setLevel(logging.INFO)
        logger.propagate = False
        for h in list(logger.handlers):
            h.close()
            logger.removeHandler(h)
        handler = logging.FileHandler(self.log_path, encoding="utf-8")
        handler.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(message)s"))
        logger.addHandler(handler)
        return logger

    def close(self) -> None:
        self.clear_faults()
        for h in list(self.logger.handlers):
            h.close()
            self.logger.removeHandler(h)

    def _cpu_burner(self) -> None:
        """Bounded busy-work loop that creates measurable CPU load without starving the OS."""
        while not self._cpu_stop_event.is_set():
            end = time.perf_counter() + 0.04
            x = 1.0001
            while time.perf_counter() < end:
                x = (x * 1.00003) % 9973.0
            time.sleep(0.005)

    def inject_fault(self, fault_type: str, value: Any = None) -> dict[str, Any]:
        with self._lock:
            if fault_type == "cpu_spike":
                if not self.faults["cpu_spike"]:
                    self.faults["cpu_spike"] = True
                    self._cpu_stop_event.clear()
                    for idx in range(2):
                        t = threading.Thread(
                            target=self._cpu_burner,
                            name=f"{self.node_id}-cpu-burn-{idx}",
                            daemon=True,
                        )
                        t.start()
                        self._cpu_threads.append(t)
                    self.logger.warning("Fault injected: cpu_spike enabled")
                return {"injected": "cpu_spike", "faults": dict(self.faults)}

            if fault_type == "network_delay":
                delay = int(value) if value is not None else 150
                self.faults["network_delay_ms"] = max(0, delay)
                self.logger.warning("Fault injected: network_delay_ms=%s", self.faults["network_delay_ms"])
                return {"injected": "network_delay", "faults": dict(self.faults)}

            if fault_type == "disk_slow":
                slow_ms = float(value) if value is not None else 75.0
                self.faults["disk_slow_ms"] = max(0.0, slow_ms)
                self.logger.warning("Fault injected: disk_slow_ms=%s", self.faults["disk_slow_ms"])
                return {"injected": "disk_slow", "faults": dict(self.faults)}

            if fault_type == "corrupt_block":
                target_key = str(value) if value else None
                corrupted = self._corrupt_local_block(target_key)
                return {"injected": "corrupt_block", "corrupted_key": corrupted, "faults": dict(self.faults)}

            raise ValueError(f"Unknown fault type: {fault_type}")

    def clear_faults(self) -> dict[str, Any]:
        with self._lock:
            self._cpu_stop_event.set()
            threads = list(self._cpu_threads)
            self._cpu_threads.clear()
            self.faults["cpu_spike"] = False
            self.faults["network_delay_ms"] = 0
            self.faults["disk_slow_ms"] = 0.0
        for t in threads:
            t.join(timeout=0.5)
        self.logger.info("All active faults cleared")
        return {"cleared": True, "faults": dict(self.faults)}

    def _safe_key_path(self, key: str) -> Path:
        sanitized = "".join(ch for ch in key if ch.isalnum() or ch in ("-", "_", "."))
        if not sanitized:
            raise ValueError("Invalid block key")
        return self.blocks_dir / f"{sanitized}.json"

    def put_block(self, key: str, value: str, checksum: str | None = None) -> dict[str, Any]:
        digest = checksum or sha256_hex(value)
        record = {
            "key": key,
            "value": value,
            "sha256": digest,
            "node_id": self.node_id,
            "updated_at": utc_now_iso(),
        }
        path = self._safe_key_path(key)
        path.write_text(json.dumps(record, indent=2), encoding="utf-8")
        self.logger.info("Stored block '%s' (sha256=%s...)", key, digest[:12])
        return record

    def get_block(self, key: str) -> dict[str, Any] | None:
        path = self._safe_key_path(key)
        if not path.exists():
            return None
        record = json.loads(path.read_text(encoding="utf-8"))
        actual_hash = sha256_hex(record["value"])
        record["checksum_valid"] = actual_hash == record["sha256"]
        record["actual_sha256"] = actual_hash
        return record

    def list_blocks(self) -> list[dict[str, Any]]:
        results: list[dict[str, Any]] = []
        for path in sorted(self.blocks_dir.glob("*.json")):
            record = json.loads(path.read_text(encoding="utf-8"))
            actual_hash = sha256_hex(record["value"])
            results.append(
                {
                    "key": record["key"],
                    "sha256": record["sha256"],
                    "actual_sha256": actual_hash,
                    "checksum_valid": actual_hash == record["sha256"],
                    "updated_at": record["updated_at"],
                }
            )
        return results

    def _corrupt_local_block(self, target_key: str | None) -> str:
        files = sorted(self.blocks_dir.glob("*.json"))
        if not files:
            # Create a sentinel block and immediately corrupt its payload so fault demo always works
            self.put_block("vm-boot-sentinel", "clean-boot-sector-v1")
            files = sorted(self.blocks_dir.glob("*.json"))
        chosen = self._safe_key_path(target_key) if target_key else files[0]
        if not chosen.exists():
            chosen = files[0]
        record = json.loads(chosen.read_text(encoding="utf-8"))
        record["value"] = f"{record['value']}::CORRUPTED_BITFLIP"
        chosen.write_text(json.dumps(record, indent=2), encoding="utf-8")
        self.logger.error("Fault injected: silent bit-flip corruption on block '%s'", record["key"])
        return record["key"]

    def get_health(self) -> dict[str, Any]:
        with self._lock:
            faults = dict(self.faults)
        degraded = bool(
            faults["cpu_spike"] or faults["network_delay_ms"] > 0 or faults["disk_slow_ms"] > 0
        )
        return {
            "node_id": self.node_id,
            "host": self.host,
            "port": self.port,
            "pid": os.getpid(),
            "status": "DEGRADED" if degraded else "HEALTHY",
            "uptime_sec": round(time.monotonic() - self.started_at, 2),
            "faults": faults,
            "timestamp": utc_now_iso(),
        }

    def get_metrics(self) -> dict[str, Any]:
        with self._lock:
            faults = dict(self.faults)

        # Measure a tiny local disk probe latency on node's data dir
        probe_file = self.data_dir / ".io_probe"
        t0 = time.perf_counter()
        probe_file.write_bytes(b"clusterpulse-io-probe")
        _ = probe_file.read_bytes()
        measured_io_ms = (time.perf_counter() - t0) * 1000.0

        host_cpu = psutil.cpu_percent(interval=None)
        proc_cpu = self.process.cpu_percent(interval=None)
        mem = psutil.virtual_memory()
        disk = psutil.disk_usage(str(self.data_dir))
        rss_mb = self.process.memory_info().rss / (1024 * 1024)

        effective_cpu_pct = min(100.0, max(host_cpu, 93.5) if faults["cpu_spike"] else host_cpu)
        cpu_ready_ms = 36.5 if faults["cpu_spike"] else round(max(0.5, host_cpu * 0.08), 2)
        effective_io_ms = round(measured_io_ms + float(faults["disk_slow_ms"]), 2)

        blocks = self.list_blocks()
        corrupt_count = sum(1 for b in blocks if not b["checksum_valid"])

        return {
            "node_id": self.node_id,
            "pid": os.getpid(),
            "timestamp": utc_now_iso(),
            "host_cpu_pct": round(effective_cpu_pct, 2),
            "raw_host_cpu_pct": round(host_cpu, 2),
            "process_cpu_pct": round(proc_cpu, 2),
            "cpu_ready_ms": cpu_ready_ms,
            "host_mem_pct": round(mem.percent, 2),
            "process_rss_mb": round(rss_mb, 2),
            "process_threads": self.process.num_threads(),
            "disk_usage_pct": round(disk.percent, 2),
            "io_latency_ms": effective_io_ms,
            "stored_blocks": len(blocks),
            "corrupted_blocks": corrupt_count,
            "faults": faults,
        }


def make_handler(state: NodeState) -> type[BaseHTTPRequestHandler]:
    class NodeRequestHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return  # Keep stdout clean; node logs go to node.log

        def _apply_network_delay(self) -> None:
            delay_ms = int(state.faults.get("network_delay_ms", 0))
            if delay_ms > 0:
                time.sleep(delay_ms / 1000.0)

        def _send_json(self, code: int, payload: dict[str, Any]) -> None:
            body = json.dumps(payload).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _read_json_body(self) -> dict[str, Any]:
            length = int(self.headers.get("Content-Length", "0"))
            if length <= 0:
                return {}
            raw = self.rfile.read(length).decode("utf-8")
            return json.loads(raw) if raw else {}

        def do_GET(self) -> None:  # noqa: N802
            self._apply_network_delay()
            parsed = urlparse(self.path)
            if parsed.path == "/health":
                self._send_json(HTTPStatus.OK, state.get_health())
                return
            if parsed.path == "/metrics":
                self._send_json(HTTPStatus.OK, state.get_metrics())
                return
            if parsed.path == "/storage/list":
                self._send_json(HTTPStatus.OK, {"node_id": state.node_id, "blocks": state.list_blocks()})
                return
            if parsed.path == "/storage/get":
                params = parse_qs(parsed.query)
                key = params.get("key", [""])[0]
                if not key:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Missing key parameter"})
                    return
                block = state.get_block(key)
                if block is None:
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Block '{key}' not found"})
                    return
                self._send_json(HTTPStatus.OK, block)
                return
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "Unknown endpoint"})

        def do_POST(self) -> None:  # noqa: N802
            self._apply_network_delay()
            parsed = urlparse(self.path)
            try:
                body = self._read_json_body()
            except json.JSONDecodeError as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"Invalid JSON: {exc}"})
                return

            if parsed.path == "/storage/put":
                key = str(body.get("key", "")).strip()
                value = str(body.get("value", ""))
                checksum = body.get("sha256")
                if not key:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Missing block key"})
                    return
                record = state.put_block(key, value, checksum=checksum)
                self._send_json(HTTPStatus.OK, record)
                return

            if parsed.path == "/fault/inject":
                fault_type = str(body.get("type", "")).strip()
                value = body.get("value")
                try:
                    res = state.inject_fault(fault_type, value)
                    self._send_json(HTTPStatus.OK, res)
                except ValueError as exc:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
                return

            if parsed.path == "/fault/clear":
                self._send_json(HTTPStatus.OK, state.clear_faults())
                return

            self._send_json(HTTPStatus.NOT_FOUND, {"error": "Unknown endpoint"})

    return NodeRequestHandler


def create_node_server(
    node_id: str, host: str, port: int, data_dir: Path
) -> tuple[ThreadingHTTPServer, NodeState]:
    state = NodeState(node_id=node_id, host=host, port=port, data_dir=data_dir)
    server = ThreadingHTTPServer((host, port), make_handler(state))
    server.daemon_threads = True
    return server, state


def main() -> None:
    parser = argparse.ArgumentParser(description="ClusterPulse Worker Node Daemon")
    parser.add_argument("--node-id", required=True, help="Unique node identifier (e.g., node-1)")
    parser.add_argument("--host", default="127.0.0.1", help="Bind host")
    parser.add_argument("--port", type=int, required=True, help="Bind TCP port")
    parser.add_argument("--data-dir", default="cluster_data", help="Base directory for node data")
    args = parser.parse_args()

    server, state = create_node_server(args.node_id, args.host, args.port, Path(args.data_dir))

    def shutdown_handler(_signum: int, _frame: Any) -> None:
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGINT, shutdown_handler)
    signal.signal(signal.SIGTERM, shutdown_handler)

    try:
        server.serve_forever(poll_interval=0.25)
    finally:
        state.close()
        server.server_close()


if __name__ == "__main__":
    main()
