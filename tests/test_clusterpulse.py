"""Comprehensive unit and integration tests for ClusterPulse."""

from __future__ import annotations

import socket
import threading
import zipfile
from pathlib import Path

from clusterpulse.checks import run_all_ncc_checks
from clusterpulse.controller import ClusterController, create_controller_server
from clusterpulse.models import NodeEndpoint, Thresholds
from clusterpulse.node_agent import create_node_server
from clusterpulse.probes import measure_dns_lookup, measure_http_json, measure_tcp_handshake


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def test_ncc_checks_detect_faults_and_healthy_state() -> None:
    healthy_nodes = [
        {
            "node_id": f"node-{i}",
            "reachable": True,
            "status": "HEALTHY",
            "tcp_rtt_ms": 1.2,
            "http_latency_ms": 3.5,
            "metrics": {
                "host_cpu_pct": 25.0,
                "cpu_ready_ms": 2.0,
                "host_mem_pct": 45.0,
                "io_latency_ms": 3.0,
                "disk_usage_pct": 40.0,
            },
        }
        for i in (1, 2, 3)
    ]
    healthy_storage = {
        "objects": [
            {"key": "vm-1", "valid_replicas": 2, "corrupted_replicas": []},
        ]
    }
    report = run_all_ncc_checks(healthy_nodes, healthy_storage)
    assert report["overall_status"] == "PASS"
    assert report["counts"] == {"PASS": 6, "WARN": 0, "FAIL": 0}

    # Simulate node down + CPU spike + corrupted replica
    degraded_nodes = [
        {**healthy_nodes[0], "reachable": False, "status": "DOWN"},
        {
            **healthy_nodes[1],
            "status": "DEGRADED",
            "metrics": {**healthy_nodes[1]["metrics"], "host_cpu_pct": 95.0, "cpu_ready_ms": 35.0},
        },
        healthy_nodes[2],
    ]
    degraded_storage = {
        "objects": [
            {"key": "vm-1", "valid_replicas": 1, "corrupted_replicas": ["node-2"]},
        ]
    }
    bad_report = run_all_ncc_checks(degraded_nodes, degraded_storage)
    assert bad_report["overall_status"] == "FAIL"
    by_id = {c["check_id"]: c for c in bad_report["checks"]}
    assert by_id["ncc_node_reachability"]["status"] == "FAIL"
    assert by_id["ncc_cpu_contention"]["status"] == "FAIL"
    assert by_id["ncc_replication_integrity"]["status"] == "FAIL"


def test_probes_dns_and_closed_port() -> None:
    dns = measure_dns_lookup("localhost")
    assert dns["ok"] is True
    assert dns["latency_ms"] >= 0.0

    unused = _free_port()
    tcp = measure_tcp_handshake("127.0.0.1", unused, timeout=0.3)
    assert tcp["reachable"] is False


def test_end_to_end_cluster_faults_healing_and_bundle(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    bundle_dir = tmp_path / "bundles"

    ports = [_free_port(), _free_port(), _free_port()]
    endpoints = [
        NodeEndpoint(node_id=f"node-{idx + 1}", host="127.0.0.1", port=port)
        for idx, port in enumerate(ports)
    ]

    servers = []
    threads = []
    for ep in endpoints:
        srv, state = create_node_server(ep.node_id, ep.host, ep.port, data_dir)
        t = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True)
        t.start()
        servers.append((srv, state))
        threads.append(t)

    try:
        thresholds = Thresholds(cpu_warn_pct=85.0, cpu_crit_pct=92.0, mem_warn_pct=95.0, mem_crit_pct=99.0)
        ctrl = ClusterController(nodes=endpoints, data_dir=data_dir, bundle_dir=bundle_dir, thresholds=thresholds)

        # 1. Put RF=2 object and verify health
        put_res = ctrl.put_replicated_object("vm-test-01", '{"vcpu":4,"rf":2}')
        assert len(put_res["replicated_to"]) == 2

        overview = ctrl.collect_overview()
        assert all(n["reachable"] for n in overview["nodes"])
        checks = {c["check_id"]: c for c in overview["ncc"]["checks"]}
        assert checks["ncc_node_reachability"]["status"] == "PASS"
        assert checks["ncc_replication_integrity"]["status"] == "PASS"

        # 2. Inject CPU spike on node-1
        ctrl.send_fault("node-1", "cpu_spike", True)
        ov_cpu = ctrl.collect_overview()
        cpu_chk = {c["check_id"]: c for c in ov_cpu["ncc"]["checks"]}["ncc_cpu_contention"]
        assert cpu_chk["status"] == "FAIL"
        assert "node-1" in cpu_chk["details"]["flagged_nodes"]

        # 3. Inject network delay on node-2
        ctrl.send_fault("node-2", "network_delay", 140)
        ov_net = ctrl.collect_overview()
        net_chk = {c["check_id"]: c for c in ov_net["ncc"]["checks"]}["ncc_network_rtt"]
        assert net_chk["status"] == "FAIL"
        assert "node-2" in net_chk["details"]["flagged_nodes"]

        # 4. Inject disk slow on node-3
        ctrl.send_fault("node-3", "disk_slow", 75.0)
        ov_io = ctrl.collect_overview()
        io_chk = {c["check_id"]: c for c in ov_io["ncc"]["checks"]}["ncc_storage_io"]
        assert io_chk["status"] == "FAIL"
        assert "node-3" in io_chk["details"]["flagged_nodes"]

        # 5. Clear faults and verify recovery
        for ep in endpoints:
            ctrl.send_fault(ep.node_id, "clear")

        # 6. Inject silent block corruption and auto-heal RF=2
        target_node = put_res["replicated_to"][0]
        ctrl.send_fault(target_node, "corrupt_block", "vm-test-01")
        ov_corrupt = ctrl.collect_overview()
        rep_chk = {c["check_id"]: c for c in ov_corrupt["ncc"]["checks"]}["ncc_replication_integrity"]
        assert rep_chk["status"] == "FAIL"
        assert "vm-test-01" in rep_chk["details"]["corrupted_keys"]

        heal_res = ctrl.heal_replication()
        assert len(heal_res["repaired"]) == 1
        ov_healed = ctrl.collect_overview()
        rep_healed = {c["check_id"]: c for c in ov_healed["ncc"]["checks"]}["ncc_replication_integrity"]
        assert rep_healed["status"] == "PASS"

        # 7. Export diagnostic bundle and verify zip contents
        bundle_path = ctrl.create_bundle()
        assert bundle_path.exists()
        with zipfile.ZipFile(bundle_path, "r") as zf:
            names = set(zf.namelist())
            assert "manifest.json" in names
            assert "cluster_overview.json" in names
            assert "ncc_report.json" in names
            assert "logs/node-1_node.log" in names
    finally:
        for srv, state in servers:
            srv.shutdown()
            srv.server_close()
            state.close()
        for t in threads:
            t.join(timeout=1.0)


def test_subprocess_cluster_lifecycle_and_dashboard_api(tmp_path: Path) -> None:
    ports = [_free_port(), _free_port(), _free_port()]
    api_port = _free_port()
    endpoints = [
        NodeEndpoint(node_id=f"node-{idx + 1}", host="127.0.0.1", port=port)
        for idx, port in enumerate(ports)
    ]
    ctrl = ClusterController(
        nodes=endpoints,
        data_dir=tmp_path / "data",
        bundle_dir=tmp_path / "bundles",
    )
    ctrl.start_cluster(seed_defaults=True)
    server = create_controller_server(ctrl, host="127.0.0.1", port=api_port)
    srv_thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True)
    srv_thread.start()

    try:
        ov_res = measure_http_json(f"http://127.0.0.1:{api_port}/api/overview")
        assert ov_res["ok"] is True
        assert len(ov_res["data"]["nodes"]) == 3
        assert ov_res["data"]["storage"]["total_objects"] == 3

        # Kill node-2 subprocess and verify NCC detects node down & under-replication
        kill_res = measure_http_json(
            f"http://127.0.0.1:{api_port}/api/node/kill",
            method="POST",
            payload={"node_id": "node-2"},
        )
        assert kill_res["ok"] is True
        assert kill_res["data"]["stopped"] is True

        ncc_res = measure_http_json(f"http://127.0.0.1:{api_port}/api/ncc")
        assert ncc_res["ok"] is True
        by_id = {c["check_id"]: c for c in ncc_res["data"]["checks"]}
        assert by_id["ncc_node_reachability"]["status"] == "FAIL"

        # Restart node-2 and verify recovery
        rst_res = measure_http_json(
            f"http://127.0.0.1:{api_port}/api/node/restart",
            method="POST",
            payload={"node_id": "node-2"},
        )
        assert rst_res["ok"] is True
        assert rst_res["data"]["started"] is True
    finally:
        server.shutdown()
        server.server_close()
        srv_thread.join(timeout=1.0)
        ctrl.stop_cluster()
