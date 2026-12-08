"""Shared data models and thresholds for ClusterPulse."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any


@dataclass(frozen=True)
class Thresholds:
    """Health check thresholds inspired by hyperconverged infrastructure monitoring."""

    cpu_warn_pct: float = 70.0
    cpu_crit_pct: float = 90.0
    cpu_ready_warn_ms: float = 15.0
    cpu_ready_crit_ms: float = 30.0
    mem_warn_pct: float = 80.0
    mem_crit_pct: float = 92.0
    disk_usage_warn_pct: float = 80.0
    disk_usage_crit_pct: float = 92.0
    io_latency_warn_ms: float = 20.0
    io_latency_crit_ms: float = 50.0
    tcp_rtt_warn_ms: float = 25.0
    tcp_rtt_crit_ms: float = 100.0
    replication_factor: int = 2


DEFAULT_THRESHOLDS = Thresholds()


@dataclass(frozen=True)
class NodeEndpoint:
    """Network endpoint configuration for a cluster node."""

    node_id: str
    host: str
    port: int

    @property
    def base_url(self) -> str:
        return f"http://{self.host}:{self.port}"


@dataclass
class HealthCheckResult:
    """Outcome of a single automated NCC-style cluster health check."""

    check_id: str
    name: str
    status: str  # "PASS", "WARN", or "FAIL"
    summary: str
    remediation: str
    details: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class AlertEvent:
    """Structured alert recorded when a node or cluster check degrades."""

    timestamp: str
    severity: str  # "INFO", "WARNING", "CRITICAL"
    source: str
    message: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)
