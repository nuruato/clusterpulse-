"""NCC-style automated cluster health check suite for ClusterPulse."""

from __future__ import annotations

from typing import Any

from clusterpulse.models import DEFAULT_THRESHOLDS, HealthCheckResult, Thresholds


def _worst_status(statuses: list[str]) -> str:
    if "FAIL" in statuses:
        return "FAIL"
    if "WARN" in statuses:
        return "WARN"
    return "PASS"


def check_node_reachability(nodes: list[dict[str, Any]]) -> HealthCheckResult:
    down = [n["node_id"] for n in nodes if not n.get("reachable")]
    degraded = [n["node_id"] for n in nodes if n.get("reachable") and n.get("status") == "DEGRADED"]
    if down:
        return HealthCheckResult(
            check_id="ncc_node_reachability",
            name="Node Reachability & Heartbeat",
            status="FAIL",
            summary=f"Unreachable node(s): {', '.join(down)}",
            remediation="Inspect node process status, verify listening TCP ports, and check node.log for crashes.",
            details={"down_nodes": down, "degraded_nodes": degraded},
        )
    if degraded:
        return HealthCheckResult(
            check_id="ncc_node_reachability",
            name="Node Reachability & Heartbeat",
            status="WARN",
            summary=f"All {len(nodes)} nodes reachable; degraded state on: {', '.join(degraded)}",
            remediation="Review active fault flags or resource saturation on degraded nodes.",
            details={"down_nodes": [], "degraded_nodes": degraded},
        )
    return HealthCheckResult(
        check_id="ncc_node_reachability",
        name="Node Reachability & Heartbeat",
        status="PASS",
        summary=f"All {len(nodes)} cluster nodes responded to TCP & HTTP health probes.",
        remediation="No action required.",
        details={"down_nodes": [], "degraded_nodes": []},
    )


def check_cpu_contention(
    nodes: list[dict[str, Any]], thresholds: Thresholds = DEFAULT_THRESHOLDS
) -> HealthCheckResult:
    statuses: list[str] = []
    flagged: dict[str, dict[str, Any]] = {}
    for n in nodes:
        m = n.get("metrics") or {}
        if not n.get("reachable") or not m:
            continue
        cpu = float(m.get("host_cpu_pct", 0.0))
        ready = float(m.get("cpu_ready_ms", 0.0))
        if cpu >= thresholds.cpu_crit_pct or ready >= thresholds.cpu_ready_crit_ms:
            statuses.append("FAIL")
            flagged[n["node_id"]] = {"cpu_pct": cpu, "cpu_ready_ms": ready, "level": "CRITICAL"}
        elif cpu >= thresholds.cpu_warn_pct or ready >= thresholds.cpu_ready_warn_ms:
            statuses.append("WARN")
            flagged[n["node_id"]] = {"cpu_pct": cpu, "cpu_ready_ms": ready, "level": "WARNING"}
        else:
            statuses.append("PASS")

    overall = _worst_status(statuses) if statuses else "WARN"
    if overall == "PASS":
        summary = "CPU utilization and CPU ready times are within healthy thresholds."
        remediation = "No action required."
    elif overall == "WARN":
        summary = f"Elevated CPU load or contention on {', '.join(flagged.keys())}."
        remediation = "Inspect top CPU consumers and rebalance workloads or clear stress faults."
    else:
        summary = f"Critical CPU contention detected on {', '.join(flagged.keys())}."
        remediation = "Check runaway threads/processes, verify vCPU oversubscription, and migrate workloads."

    return HealthCheckResult(
        check_id="ncc_cpu_contention",
        name="CPU Utilization & Ready-Time Contention",
        status=overall,
        summary=summary,
        remediation=remediation,
        details={"flagged_nodes": flagged},
    )


def check_memory_pressure(
    nodes: list[dict[str, Any]], thresholds: Thresholds = DEFAULT_THRESHOLDS
) -> HealthCheckResult:
    statuses: list[str] = []
    flagged: dict[str, float] = {}
    for n in nodes:
        m = n.get("metrics") or {}
        if not n.get("reachable") or not m:
            continue
        mem_pct = float(m.get("host_mem_pct", 0.0))
        if mem_pct >= thresholds.mem_crit_pct:
            statuses.append("FAIL")
            flagged[n["node_id"]] = mem_pct
        elif mem_pct >= thresholds.mem_warn_pct:
            statuses.append("WARN")
            flagged[n["node_id"]] = mem_pct
        else:
            statuses.append("PASS")

    overall = _worst_status(statuses) if statuses else "WARN"
    summary = (
        "Memory usage is within normal operating limits."
        if overall == "PASS"
        else f"High memory pressure on {', '.join(flagged.keys())}."
    )
    remediation = (
        "No action required."
        if overall == "PASS"
        else "Inspect RSS usage per node process and check for memory leaks or swap thrashing."
    )
    return HealthCheckResult(
        check_id="ncc_memory_pressure",
        name="Memory Pressure Check",
        status=overall,
        summary=summary,
        remediation=remediation,
        details={"flagged_nodes": flagged},
    )


def check_storage_io_latency(
    nodes: list[dict[str, Any]], thresholds: Thresholds = DEFAULT_THRESHOLDS
) -> HealthCheckResult:
    statuses: list[str] = []
    flagged: dict[str, dict[str, float]] = {}
    for n in nodes:
        m = n.get("metrics") or {}
        if not n.get("reachable") or not m:
            continue
        io_ms = float(m.get("io_latency_ms", 0.0))
        disk_pct = float(m.get("disk_usage_pct", 0.0))
        if io_ms >= thresholds.io_latency_crit_ms or disk_pct >= thresholds.disk_usage_crit_pct:
            statuses.append("FAIL")
            flagged[n["node_id"]] = {"io_latency_ms": io_ms, "disk_usage_pct": disk_pct}
        elif io_ms >= thresholds.io_latency_warn_ms or disk_pct >= thresholds.disk_usage_warn_pct:
            statuses.append("WARN")
            flagged[n["node_id"]] = {"io_latency_ms": io_ms, "disk_usage_pct": disk_pct}
        else:
            statuses.append("PASS")

    overall = _worst_status(statuses) if statuses else "WARN"
    summary = (
        "Storage I/O latency and disk capacity are healthy."
        if overall == "PASS"
        else f"Storage I/O degradation or capacity pressure on {', '.join(flagged.keys())}."
    )
    remediation = (
        "No action required."
        if overall == "PASS"
        else "Check disk queue depth, underlying storage IOPS contention, and free capacity."
    )
    return HealthCheckResult(
        check_id="ncc_storage_io",
        name="Storage I/O Latency & Capacity",
        status=overall,
        summary=summary,
        remediation=remediation,
        details={"flagged_nodes": flagged},
    )


def check_network_rtt(
    nodes: list[dict[str, Any]], thresholds: Thresholds = DEFAULT_THRESHOLDS
) -> HealthCheckResult:
    statuses: list[str] = []
    flagged: dict[str, dict[str, float]] = {}
    for n in nodes:
        if not n.get("reachable"):
            continue
        tcp_ms = float(n.get("tcp_rtt_ms", 0.0))
        http_ms = float(n.get("http_latency_ms", 0.0))
        if tcp_ms >= thresholds.tcp_rtt_crit_ms or http_ms >= thresholds.tcp_rtt_crit_ms:
            statuses.append("FAIL")
            flagged[n["node_id"]] = {"tcp_rtt_ms": tcp_ms, "http_latency_ms": http_ms}
        elif tcp_ms >= thresholds.tcp_rtt_warn_ms or http_ms >= thresholds.tcp_rtt_warn_ms:
            statuses.append("WARN")
            flagged[n["node_id"]] = {"tcp_rtt_ms": tcp_ms, "http_latency_ms": http_ms}
        else:
            statuses.append("PASS")

    overall = _worst_status(statuses) if statuses else "WARN"
    summary = (
        "Inter-node TCP handshake and HTTP probe latencies are optimal."
        if overall == "PASS"
        else f"Elevated network probe latency detected for {', '.join(flagged.keys())}."
    )
    remediation = (
        "No action required."
        if overall == "PASS"
        else "Inspect packet drops, virtual switch/MTU settings, or injected network delay faults."
    )
    return HealthCheckResult(
        check_id="ncc_network_rtt",
        name="Network Probe & Socket RTT",
        status=overall,
        summary=summary,
        remediation=remediation,
        details={"flagged_nodes": flagged},
    )


def check_replication_factor(
    storage_summary: dict[str, Any], thresholds: Thresholds = DEFAULT_THRESHOLDS
) -> HealthCheckResult:
    objects = storage_summary.get("objects", [])
    corrupted = [o["key"] for o in objects if o.get("corrupted_replicas")]
    unavailable = [o["key"] for o in objects if o.get("valid_replicas", 0) == 0]
    under_replicated = [
        o["key"]
        for o in objects
        if 0 < o.get("valid_replicas", 0) < thresholds.replication_factor
    ]

    if unavailable or corrupted:
        return HealthCheckResult(
            check_id="ncc_replication_integrity",
            name=f"Storage RF={thresholds.replication_factor} & Checksum Integrity",
            status="FAIL",
            summary=(
                f"Integrity/availability fault: corrupted={corrupted or 'none'}, "
                f"zero-valid-replica={unavailable or 'none'}."
            ),
            remediation="Quarantine corrupted replica, re-replicate from surviving valid copy, and audit disk health.",
            details={
                "corrupted_keys": corrupted,
                "unavailable_keys": unavailable,
                "under_replicated_keys": under_replicated,
            },
        )
    if under_replicated:
        return HealthCheckResult(
            check_id="ncc_replication_integrity",
            name=f"Storage RF={thresholds.replication_factor} & Checksum Integrity",
            status="WARN",
            summary=f"Under-replicated object(s) (< RF={thresholds.replication_factor}): {', '.join(under_replicated)}",
            remediation="Restore offline node(s) and trigger replica healing to restore RF=2 resilience.",
            details={
                "corrupted_keys": [],
                "unavailable_keys": [],
                "under_replicated_keys": under_replicated,
            },
        )
    return HealthCheckResult(
        check_id="ncc_replication_integrity",
        name=f"Storage RF={thresholds.replication_factor} & Checksum Integrity",
        status="PASS",
        summary=f"All {len(objects)} tracked object(s) satisfy RF={thresholds.replication_factor} with valid SHA-256 checksums.",
        remediation="No action required.",
        details={"total_objects": len(objects)},
    )


def run_all_ncc_checks(
    nodes: list[dict[str, Any]],
    storage_summary: dict[str, Any],
    thresholds: Thresholds = DEFAULT_THRESHOLDS,
) -> dict[str, Any]:
    """Run the full NCC-style health check suite and aggregate cluster posture."""
    results = [
        check_node_reachability(nodes),
        check_cpu_contention(nodes, thresholds),
        check_memory_pressure(nodes, thresholds),
        check_storage_io_latency(nodes, thresholds),
        check_network_rtt(nodes, thresholds),
        check_replication_factor(storage_summary, thresholds),
    ]
    counts = {
        "PASS": sum(1 for r in results if r.status == "PASS"),
        "WARN": sum(1 for r in results if r.status == "WARN"),
        "FAIL": sum(1 for r in results if r.status == "FAIL"),
    }
    overall = _worst_status([r.status for r in results])
    return {
        "overall_status": overall,
        "counts": counts,
        "checks": [r.to_dict() for r in results],
    }
