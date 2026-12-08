"""ClusterPulse CLI (`clusterctl.py`) for cluster lifecycle, NCC checks, faults, and bundle export."""

from __future__ import annotations

import argparse
import json
import sys
import time
from typing import Any

from clusterpulse.controller import ClusterController, create_controller_server
from clusterpulse.probes import measure_http_json

DEFAULT_API = "http://127.0.0.1:8000"


def _print_ncc(ncc: dict[str, Any]) -> None:
    print(f"\n=== ClusterPulse NCC Health Check (Overall: {ncc['overall_status']}) ===")
    counts = ncc["counts"]
    print(f"Summary: PASS={counts['PASS']}  WARN={counts['WARN']}  FAIL={counts['FAIL']}\n")
    for chk in ncc["checks"]:
        print(f"[{chk['status']:4}] {chk['name']} ({chk['check_id']})")
        print(f"       Finding:     {chk['summary']}")
        if chk["status"] != "PASS":
            print(f"       Remediation: {chk['remediation']}")
    print()


def _print_status(overview: dict[str, Any]) -> None:
    print(f"\nCluster Status: {overview['cluster_status']}  |  Timestamp: {overview['timestamp']}")
    print("-" * 82)
    print(f"{'NODE':<10} {'STATUS':<10} {'TCP RTT':<10} {'CPU %':<10} {'MEM %':<10} {'IO LAT':<10} {'BLOCKS'}")
    print("-" * 82)
    for n in overview["nodes"]:
        m = n.get("metrics") or {}
        tcp = f"{n['tcp_rtt_ms']}ms" if n["reachable"] else "TIMEOUT"
        cpu = f"{m.get('host_cpu_pct', '-') }%" if n["reachable"] else "-"
        mem = f"{m.get('host_mem_pct', '-') }%" if n["reachable"] else "-"
        io = f"{m.get('io_latency_ms', '-') }ms" if n["reachable"] else "-"
        blk = f"{m.get('stored_blocks', 0)} ({m.get('corrupted_blocks', 0)} bad)" if n["reachable"] else "-"
        print(f"{n['node_id']:<10} {n['status']:<10} {tcp:<10} {cpu:<10} {mem:<10} {io:<10} {blk}")
    print("-" * 82)


def cmd_up(args: argparse.Namespace) -> int:
    ctrl = ClusterController()
    print("[ClusterPulse] Starting 3-node local cluster (node-1:9001, node-2:9002, node-3:9003)...")
    ctrl.start_cluster(seed_defaults=True)
    ctrl.start_background_polling(interval_sec=3.0)
    server = create_controller_server(ctrl, host="127.0.0.1", port=args.port)
    print(f"[ClusterPulse] Dashboard & API live at http://127.0.0.1:{args.port}")
    print("[ClusterPulse] Press Ctrl+C to shut down all nodes cleanly.")
    try:
        server.serve_forever(poll_interval=0.5)
    except KeyboardInterrupt:
        print("\n[ClusterPulse] Shutting down cluster...")
    finally:
        server.shutdown()
        server.server_close()
        ctrl.stop_cluster()
    return 0


def _call_api_or_fallback(api_url: str, path: str, method: str = "GET", payload: dict[str, Any] | None = None) -> dict[str, Any]:
    res = measure_http_json(f"{api_url}{path}", method=method, payload=payload, timeout=5.0)
    if res["ok"]:
        return res["data"]
    raise RuntimeError(f"Controller at {api_url} unreachable ({res['error']}). Start it first with: python clusterctl.py up")


def main() -> int:
    parser = argparse.ArgumentParser(description="ClusterPulse CLI")
    parser.add_argument("--api", default=DEFAULT_API, help="Controller API URL (default: http://127.0.0.1:8000)")
    sub = parser.add_subparsers(dest="command", required=True)

    p_up = sub.add_parser("up", help="Start 3-node cluster + controller web dashboard")
    p_up.add_argument("--port", type=int, default=8000, help="Dashboard/API port (default: 8000)")

    sub.add_parser("status", help="Show live node telemetry and cluster status")
    sub.add_parser("ncc", help="Run NCC-style automated health checks")

    p_put = sub.add_parser("put", help="Write an RF=2 replicated object across healthy nodes")
    p_put.add_argument("key")
    p_put.add_argument("value")

    sub.add_parser("heal", help="Auto-heal under-replicated or corrupted RF=2 objects")

    p_fault = sub.add_parser("fault", help="Inject or clear a fault on a node")
    p_fault.add_argument("node_id", choices=["node-1", "node-2", "node-3"])
    p_fault.add_argument("fault_type", choices=["cpu_spike", "network_delay", "disk_slow", "corrupt_block", "clear"])
    p_fault.add_argument("--value", default=None, help="Optional value (delay ms, disk ms, or block key)")

    p_kill = sub.add_parser("kill", help="Simulate a node crash")
    p_kill.add_argument("node_id", choices=["node-1", "node-2", "node-3"])

    p_restart = sub.add_parser("restart", help="Restart a stopped node")
    p_restart.add_argument("node_id", choices=["node-1", "node-2", "node-3"])

    sub.add_parser("bundle", help="Export diagnostic .zip bundle")

    args = parser.parse_args()

    if args.command == "up":
        return cmd_up(args)

    try:
        if args.command == "status":
            data = _call_api_or_fallback(args.api, "/api/overview")
            _print_status(data)
        elif args.command == "ncc":
            data = _call_api_or_fallback(args.api, "/api/ncc")
            _print_ncc(data)
        elif args.command == "put":
            data = _call_api_or_fallback(
                args.api, "/api/storage/put", method="POST", payload={"key": args.key, "value": args.value}
            )
            print(json.dumps(data, indent=2))
        elif args.command == "heal":
            data = _call_api_or_fallback(args.api, "/api/storage/heal", method="POST", payload={})
            print(json.dumps(data, indent=2))
        elif args.command == "fault":
            val: Any = args.value
            if val is not None and args.fault_type in ("network_delay", "disk_slow"):
                val = float(val)
            data = _call_api_or_fallback(
                args.api,
                "/api/fault",
                method="POST",
                payload={"node_id": args.node_id, "type": args.fault_type, "value": val},
            )
            print(json.dumps(data, indent=2))
        elif args.command == "kill":
            data = _call_api_or_fallback(
                args.api, "/api/node/kill", method="POST", payload={"node_id": args.node_id}
            )
            print(json.dumps(data, indent=2))
        elif args.command == "restart":
            data = _call_api_or_fallback(
                args.api, "/api/node/restart", method="POST", payload={"node_id": args.node_id}
            )
            print(json.dumps(data, indent=2))
        elif args.command == "bundle":
            data = _call_api_or_fallback(args.api, "/api/bundle", method="POST", payload={})
            print(json.dumps(data, indent=2))
    except RuntimeError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
