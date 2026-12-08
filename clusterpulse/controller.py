"""ClusterPulse Controller: process orchestration, RF=2 storage, NCC checks, alerts, and HTTP API."""

from __future__ import annotations

import json
import subprocess
import sys
import threading
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

from clusterpulse.bundle import export_diagnostic_bundle
from clusterpulse.checks import run_all_ncc_checks
from clusterpulse.models import DEFAULT_THRESHOLDS, AlertEvent, NodeEndpoint, Thresholds
from clusterpulse.node_agent import sha256_hex
from clusterpulse.probes import (
    collect_host_network_summary,
    measure_dns_lookup,
    measure_http_json,
    measure_tcp_handshake,
)


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


DEFAULT_NODES: list[NodeEndpoint] = [
    NodeEndpoint(node_id="node-1", host="127.0.0.1", port=9001),
    NodeEndpoint(node_id="node-2", host="127.0.0.1", port=9002),
    NodeEndpoint(node_id="node-3", host="127.0.0.1", port=9003),
]


class ClusterController:
    """Orchestrates worker nodes, probes, RF=2 storage verification, alerts, and diagnostics."""

    def __init__(
        self,
        nodes: list[NodeEndpoint] | None = None,
        data_dir: Path | None = None,
        bundle_dir: Path | None = None,
        thresholds: Thresholds = DEFAULT_THRESHOLDS,
    ) -> None:
        self.nodes: list[NodeEndpoint] = nodes or list(DEFAULT_NODES)
        self.node_map: dict[str, NodeEndpoint] = {n.node_id: n for n in self.nodes}
        self.data_dir = Path(data_dir or "cluster_data")
        self.bundle_dir = Path(bundle_dir or "bundles")
        self.thresholds = thresholds

        self._lock = threading.Lock()
        self._processes: dict[str, subprocess.Popen[str]] = {}
        self._alerts: deque[dict[str, Any]] = deque(maxlen=50)
        self._last_node_status: dict[str, str] = {}
        self._latest_overview: dict[str, Any] | None = None
        self._poll_stop = threading.Event()
        self._poll_thread: threading.Thread | None = None

    def _record_alert(self, severity: str, source: str, message: str) -> None:
        event = AlertEvent(
            timestamp=utc_now_iso(),
            severity=severity,
            source=source,
            message=message,
        ).to_dict()
        with self._lock:
            self._alerts.appendleft(event)

    def start_node(self, node_id: str) -> bool:
        ep = self.node_map.get(node_id)
        if not ep:
            raise ValueError(f"Unknown node_id: {node_id}")
        with self._lock:
            existing = self._processes.get(node_id)
            if existing is not None and existing.poll() is None:
                return True
            proc = subprocess.Popen(
                [
                    sys.executable,
                    "-m",
                    "clusterpulse.node_agent",
                    "--node-id",
                    ep.node_id,
                    "--host",
                    ep.host,
                    "--port",
                    str(ep.port),
                    "--data-dir",
                    str(self.data_dir),
                ],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                text=True,
            )
            self._processes[node_id] = proc

        # Wait briefly for node HTTP socket to come up
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            probe = measure_tcp_handshake(ep.host, ep.port, timeout=0.3)
            if probe["reachable"]:
                self._record_alert("INFO", node_id, f"Node {node_id} online at {ep.host}:{ep.port}")
                return True
            time.sleep(0.1)
        return False

    def kill_node(self, node_id: str) -> dict[str, Any]:
        if node_id not in self.node_map:
            raise ValueError(f"Unknown node_id: {node_id}")
        with self._lock:
            proc = self._processes.get(node_id)
        if proc is not None and proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=3.0)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=2.0)
            self._record_alert("CRITICAL", node_id, f"Node {node_id} terminated (simulated node crash)")
            return {"node_id": node_id, "stopped": True}
        return {"node_id": node_id, "stopped": False, "message": "Node was not managed or already stopped"}

    def start_cluster(self, seed_defaults: bool = True) -> None:
        self.data_dir.mkdir(parents=True, exist_ok=True)
        for ep in self.nodes:
            self.start_node(ep.node_id)
        if seed_defaults:
            self.seed_default_objects()

    def stop_cluster(self) -> None:
        self.stop_background_polling()
        for node_id in list(self.node_map.keys()):
            self.kill_node(node_id)

    def seed_default_objects(self) -> None:
        """Seed sample cluster metadata objects with RF=2 if storage is empty."""
        overview = self.collect_overview()
        if overview["storage"]["objects"]:
            return
        self.put_replicated_object("vm-web-01-manifest", '{"vcpu":4,"ram_gb":16,"vlan":102,"hypervisor":"AHV"}')
        self.put_replicated_object("vm-db-01-manifest", '{"vcpu":8,"ram_gb":32,"vlan":204,"rf":2}')
        self.put_replicated_object("cluster-policy-v1", '{"compression":"lz4","dedup":true,"rf":2}')

    def _probe_single_node(self, ep: NodeEndpoint) -> dict[str, Any]:
        tcp = measure_tcp_handshake(ep.host, ep.port, timeout=1.0)
        if not tcp["reachable"]:
            return {
                "node_id": ep.node_id,
                "host": ep.host,
                "port": ep.port,
                "reachable": False,
                "status": "DOWN",
                "tcp_rtt_ms": tcp["rtt_ms"],
                "http_latency_ms": None,
                "error": tcp["error"],
                "health": None,
                "metrics": None,
                "blocks": [],
            }

        health_res = measure_http_json(f"{ep.base_url}/health", timeout=2.0)
        metrics_res = measure_http_json(f"{ep.base_url}/metrics", timeout=2.0)
        storage_res = measure_http_json(f"{ep.base_url}/storage/list", timeout=2.0)

        if not health_res["ok"]:
            return {
                "node_id": ep.node_id,
                "host": ep.host,
                "port": ep.port,
                "reachable": False,
                "status": "DOWN",
                "tcp_rtt_ms": tcp["rtt_ms"],
                "http_latency_ms": health_res["latency_ms"],
                "error": health_res["error"],
                "health": None,
                "metrics": None,
                "blocks": [],
            }

        health_data = health_res["data"] or {}
        metrics_data = metrics_res["data"] if metrics_res["ok"] else {}
        blocks = (storage_res["data"] or {}).get("blocks", []) if storage_res["ok"] else []
        status = health_data.get("status", "HEALTHY")
        if any(not b.get("checksum_valid", True) for b in blocks):
            status = "DEGRADED"

        return {
            "node_id": ep.node_id,
            "host": ep.host,
            "port": ep.port,
            "reachable": True,
            "status": status,
            "tcp_rtt_ms": tcp["rtt_ms"],
            "http_latency_ms": health_res["latency_ms"],
            "error": None,
            "health": health_data,
            "metrics": metrics_data,
            "blocks": blocks,
        }

    def summarize_storage(self, node_snapshots: list[dict[str, Any]]) -> dict[str, Any]:
        objects_map: dict[str, dict[str, Any]] = {}
        for snap in node_snapshots:
            if not snap.get("reachable"):
                continue
            nid = snap["node_id"]
            for blk in snap.get("blocks", []):
                key = blk["key"]
                entry = objects_map.setdefault(
                    key,
                    {
                        "key": key,
                        "expected_rf": self.thresholds.replication_factor,
                        "valid_replicas": 0,
                        "valid_nodes": [],
                        "corrupted_replicas": [],
                        "sha256": blk.get("sha256"),
                    },
                )
                if blk.get("checksum_valid", True):
                    entry["valid_replicas"] += 1
                    entry["valid_nodes"].append(nid)
                else:
                    entry["corrupted_replicas"].append(nid)

        objects_list = []
        for key in sorted(objects_map.keys()):
            obj = objects_map[key]
            if obj["corrupted_replicas"] or obj["valid_replicas"] == 0:
                obj["status"] = "CRITICAL"
            elif obj["valid_replicas"] < self.thresholds.replication_factor:
                obj["status"] = "DEGRADED"
            else:
                obj["status"] = "HEALTHY"
            objects_list.append(obj)

        return {
            "replication_factor": self.thresholds.replication_factor,
            "total_objects": len(objects_list),
            "objects": objects_list,
        }

    def collect_overview(self) -> dict[str, Any]:
        with ThreadPoolExecutor(max_workers=max(1, len(self.nodes))) as pool:
            node_snapshots = list(pool.map(self._probe_single_node, self.nodes))

        # Track status transitions for alerts
        for snap in node_snapshots:
            nid = snap["node_id"]
            cur = snap["status"]
            prev = self._last_node_status.get(nid)
            if prev != cur:
                self._last_node_status[nid] = cur
                if prev is not None:
                    sev = "CRITICAL" if cur == "DOWN" else ("WARNING" if cur == "DEGRADED" else "INFO")
                    self._record_alert(sev, nid, f"Node {nid} state changed: {prev} -> {cur}")

        storage_summary = self.summarize_storage(node_snapshots)
        ncc_report = run_all_ncc_checks(node_snapshots, storage_summary, self.thresholds)
        dns_probe = measure_dns_lookup("localhost")
        host_net = collect_host_network_summary()

        with self._lock:
            alerts = list(self._alerts)

        overview = {
            "timestamp": utc_now_iso(),
            "cluster_status": ncc_report["overall_status"],
            "nodes": node_snapshots,
            "storage": storage_summary,
            "ncc": ncc_report,
            "network": {
                "dns_probe": dns_probe,
                "host_summary": host_net,
            },
            "alerts": alerts,
        }
        self._latest_overview = overview
        return overview

    def put_replicated_object(self, key: str, value: str) -> dict[str, Any]:
        """Write an object to RF=2 healthy nodes with SHA-256 integrity checksum."""
        with ThreadPoolExecutor(max_workers=max(1, len(self.nodes))) as pool:
            snaps = list(pool.map(self._probe_single_node, self.nodes))

        healthy_eps = [
            self.node_map[s["node_id"]]
            for s in sorted(snaps, key=lambda x: (x["status"] != "HEALTHY", x.get("tcp_rtt_ms") or 9999))
            if s["reachable"]
        ]
        target_eps = healthy_eps[: self.thresholds.replication_factor]
        if not target_eps:
            raise RuntimeError("No reachable nodes available to write object.")

        digest = sha256_hex(value)
        placed_on: list[str] = []
        for ep in target_eps:
            res = measure_http_json(
                f"{ep.base_url}/storage/put",
                method="POST",
                payload={"key": key, "value": value, "sha256": digest},
            )
            if res["ok"]:
                placed_on.append(ep.node_id)

        self._record_alert("INFO", "storage", f"Replicated '{key}' (RF={len(placed_on)}) on {', '.join(placed_on)}")
        return {"key": key, "sha256": digest, "replicated_to": placed_on, "target_rf": self.thresholds.replication_factor}

    def heal_replication(self) -> dict[str, Any]:
        """Repair corrupted or under-replicated objects using surviving valid replicas."""
        overview = self.collect_overview()
        reachable_ids = [n["node_id"] for n in overview["nodes"] if n["reachable"]]
        repaired: list[dict[str, Any]] = []
        unrecoverable: list[str] = []

        for obj in overview["storage"]["objects"]:
            key = obj["key"]
            needs_repair = bool(obj["corrupted_replicas"]) or obj["valid_replicas"] < self.thresholds.replication_factor
            if not needs_repair:
                continue
            if not obj["valid_nodes"]:
                unrecoverable.append(key)
                continue

            source_nid = obj["valid_nodes"][0]
            source_ep = self.node_map[source_nid]
            fetch_res = measure_http_json(f"{source_ep.base_url}/storage/get?key={key}")
            if not fetch_res["ok"] or not fetch_res["data"] or not fetch_res["data"].get("checksum_valid"):
                unrecoverable.append(key)
                continue

            clean_value = fetch_res["data"]["value"]
            clean_sha = fetch_res["data"]["sha256"]

            # Repair any corrupted replica first, then add missing replicas up to RF
            targets = list(obj["corrupted_replicas"])
            for nid in reachable_ids:
                if len(obj["valid_nodes"]) + len(targets) >= self.thresholds.replication_factor:
                    break
                if nid not in obj["valid_nodes"] and nid not in targets:
                    targets.append(nid)

            healed_nodes: list[str] = []
            for tid in targets:
                ep = self.node_map[tid]
                put_res = measure_http_json(
                    f"{ep.base_url}/storage/put",
                    method="POST",
                    payload={"key": key, "value": clean_value, "sha256": clean_sha},
                )
                if put_res["ok"]:
                    healed_nodes.append(tid)

            if healed_nodes:
                repaired.append({"key": key, "source": source_nid, "healed_nodes": healed_nodes})
                self._record_alert("INFO", "storage", f"Healed '{key}' from {source_nid} -> {', '.join(healed_nodes)}")

        return {"repaired": repaired, "unrecoverable": unrecoverable}

    def send_fault(self, node_id: str, fault_type: str, value: Any = None) -> dict[str, Any]:
        ep = self.node_map.get(node_id)
        if not ep:
            raise ValueError(f"Unknown node_id: {node_id}")
        if fault_type == "clear":
            res = measure_http_json(f"{ep.base_url}/fault/clear", method="POST", payload={})
            if res["ok"]:
                self._record_alert("INFO", node_id, f"Cleared faults on {node_id}")
            return res
        res = measure_http_json(
            f"{ep.base_url}/fault/inject",
            method="POST",
            payload={"type": fault_type, "value": value},
        )
        if res["ok"]:
            self._record_alert("WARNING", node_id, f"Injected fault '{fault_type}' on {node_id}")
        return res

    def create_bundle(self) -> Path:
        overview = self.collect_overview()
        path = export_diagnostic_bundle(self.bundle_dir, self.data_dir, overview, overview["ncc"])
        self._record_alert("INFO", "bundle", f"Exported diagnostic bundle {path.name}")
        return path

    def start_background_polling(self, interval_sec: float = 3.0) -> None:
        if self._poll_thread and self._poll_thread.is_alive():
            return
        self._poll_stop.clear()

        def _loop() -> None:
            while not self._poll_stop.is_set():
                try:
                    self.collect_overview()
                except Exception:
                    pass
                self._poll_stop.wait(interval_sec)

        self._poll_thread = threading.Thread(target=_loop, name="clusterpulse-poller", daemon=True)
        self._poll_thread.start()

    def stop_background_polling(self) -> None:
        self._poll_stop.set()
        if self._poll_thread:
            self._poll_thread.join(timeout=1.5)


def make_controller_handler(controller: ClusterController) -> type[BaseHTTPRequestHandler]:
    static_index = Path(__file__).parent / "static" / "index.html"

    class ControllerHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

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
            parsed = urlparse(self.path)
            if parsed.path == "/" or parsed.path == "/index.html":
                if not static_index.exists():
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": "Dashboard UI missing"})
                    return
                html_bytes = static_index.read_bytes()
                self.send_response(HTTPStatus.OK)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(html_bytes)))
                self.end_headers()
                self.wfile.write(html_bytes)
                return

            if parsed.path == "/api/overview":
                self._send_json(HTTPStatus.OK, controller.collect_overview())
                return

            if parsed.path == "/api/ncc":
                overview = controller.collect_overview()
                self._send_json(HTTPStatus.OK, overview["ncc"])
                return

            if parsed.path == "/api/bundle/download":
                params = parse_qs(parsed.query)
                fname = Path(params.get("file", [""])[0]).name
                target = controller.bundle_dir / fname
                if not fname or not target.exists():
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": "Bundle not found"})
                    return
                data = target.read_bytes()
                self.send_response(HTTPStatus.OK)
                self.send_header("Content-Type", "application/zip")
                self.send_header("Content-Disposition", f'attachment; filename="{fname}"')
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
                return

            self._send_json(HTTPStatus.NOT_FOUND, {"error": "Unknown API endpoint"})

        def do_POST(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            try:
                body = self._read_json_body()
            except json.JSONDecodeError as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"Invalid JSON: {exc}"})
                return

            try:
                if parsed.path == "/api/fault":
                    node_id = str(body.get("node_id", ""))
                    fault_type = str(body.get("type", ""))
                    value = body.get("value")
                    res = controller.send_fault(node_id, fault_type, value)
                    self._send_json(HTTPStatus.OK, res)
                    return

                if parsed.path == "/api/node/kill":
                    res = controller.kill_node(str(body.get("node_id", "")))
                    self._send_json(HTTPStatus.OK, res)
                    return

                if parsed.path == "/api/node/restart":
                    nid = str(body.get("node_id", ""))
                    ok = controller.start_node(nid)
                    self._send_json(HTTPStatus.OK, {"node_id": nid, "started": ok})
                    return

                if parsed.path == "/api/storage/put":
                    key = str(body.get("key", "")).strip()
                    value = str(body.get("value", ""))
                    if not key:
                        self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Key is required"})
                        return
                    self._send_json(HTTPStatus.OK, controller.put_replicated_object(key, value))
                    return

                if parsed.path == "/api/storage/heal":
                    self._send_json(HTTPStatus.OK, controller.heal_replication())
                    return

                if parsed.path == "/api/bundle":
                    bundle_path = controller.create_bundle()
                    self._send_json(
                        HTTPStatus.OK,
                        {
                            "filename": bundle_path.name,
                            "path": str(bundle_path),
                            "download_url": f"/api/bundle/download?file={bundle_path.name}",
                        },
                    )
                    return
            except (ValueError, RuntimeError) as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
                return

            self._send_json(HTTPStatus.NOT_FOUND, {"error": "Unknown API endpoint"})

    return ControllerHandler


def create_controller_server(
    controller: ClusterController, host: str = "127.0.0.1", port: int = 8000
) -> ThreadingHTTPServer:
    server = ThreadingHTTPServer((host, port), make_controller_handler(controller))
    server.daemon_threads = True
    return server
