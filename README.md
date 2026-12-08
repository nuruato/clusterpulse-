# ClusterPulse

**HCI-Inspired Multi-Node Cluster Health, Network Diagnostics, RF=2 Storage & Fault-Injection Monitor**

ClusterPulse is a lightweight, zero-Docker distributed systems monitoring and diagnostics platform built in Python. It simulates a 3-node hyperconverged-style cluster using independent OS processes over localhost TCP/HTTP, collects real OS telemetry via `psutil`, runs automated **NCC-style (Nutanix Cluster Check)** health diagnostics, enforces **Replication Factor 2 (RF=2)** SHA-256 object integrity with auto-healing, and exports **Logbay-style** diagnostic support bundles.

---

## Architecture

```text
+-------------------------------------------------------------------+
|                   clusterctl.py  /  Web Dashboard                 |
|                 (CLI + Live UI on http://127.0.0.1:8000)          |
+---------------------------------+---------------------------------+
                                  |
                                  v
+-------------------------------------------------------------------+
|                        ClusterController                          |
|  - Concurrent Node Poller (TCP Handshake RTT + HTTP /health)      |
|  - RF=2 Replicated Object Placement & Auto-Heal Engine            |
|  - NCC-Style Automated Health Check Suite (6 Checks)              |
|  - Diagnostic Support Bundle Exporter (.zip)                      |
+--------+------------------------+------------------------+--------+
         |                        |                        |
         v                        v                        v
+----------------+       +----------------+       +----------------+
|     node-1     |       |     node-2     |       |     node-3     |
| 127.0.0.1:9001 |       | 127.0.0.1:9002 |       | 127.0.0.1:9003 |
| - OS Telemetry |       | - OS Telemetry |       | - OS Telemetry |
| - Block Store  |       | - Block Store  |       | - Block Store  |
| - Fault Engine |       | - Fault Engine |       | - Fault Engine |
+----------------+       +----------------+       +----------------+
```

---

## Infrastructure Concepts Demonstrated

| ClusterPulse Feature | Enterprise Cloud / HCI Concept |
| :--- | :--- |
| Multi-process nodes (`node-1..3`) | Multi-node cluster topology & heartbeat monitoring |
| `ncc` automated check runner | **Nutanix Cluster Check (NCC)** pre-flight & health audits |
| Web dashboard (`:8000`) | **Prism** cluster overview, alerts, & contention telemetry |
| RF=2 writes + SHA-256 + `heal` | **Replication Factor 2** resilience & silent bit-rot healing |
| `bundle` (`.zip` archive) | **Logbay** support diagnostic collection |
| Raw socket TCP RTT + DNS probes | Layer 3/4 reachability & network latency troubleshooting |
| Fault injection (`cpu_spike`, `network_delay`, `disk_slow`, `corrupt_block`, `kill`) | Chaos testing & Root-Cause Analysis (RCA) |

---

## Quick Start (Windows / Linux / macOS)

### 1. Create virtual environment & install dependencies

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

### 2. Start the 3-node cluster & live dashboard

```powershell
python clusterctl.py up
```

Open **http://127.0.0.1:8000** in your browser.

### 3. Run CLI commands (in a second terminal)

```powershell
# Live node telemetry table
python clusterctl.py status

# Run all 6 NCC-style health checks
python clusterctl.py ncc

# Write an RF=2 replicated object across healthy nodes
python clusterctl.py put vm-prod-01 '{"vcpu":4,"ram_gb":16,"vlan":102}'

# Inject faults & verify NCC detects them
python clusterctl.py fault node-1 cpu_spike
python clusterctl.py fault node-2 network_delay --value 150
python clusterctl.py fault node-3 disk_slow --value 75
python clusterctl.py ncc

# Clear faults & simulate silent block corruption + auto-heal
python clusterctl.py fault node-1 clear
python clusterctl.py fault node-2 clear
python clusterctl.py fault node-3 clear
python clusterctl.py fault node-1 corrupt_block
python clusterctl.py ncc
python clusterctl.py heal
python clusterctl.py ncc

# Simulate node crash and recovery
python clusterctl.py kill node-2
python clusterctl.py ncc
python clusterctl.py restart node-2

# Export diagnostic .zip support bundle
python clusterctl.py bundle
```

---

## Running Tests

```powershell
pytest -v
```

Covers:
- NCC check logic (`PASS`, `WARN`, `FAIL` across CPU contention, memory pressure, storage I/O latency, network RTT, reachability, and RF=2 integrity)
- TCP handshake & DNS probes
- End-to-end fault injection, silent block corruption detection, RF=2 auto-healing, and `.zip` bundle verification
- Multi-process node lifecycle (`start_cluster`, `kill_node`, `start_node`, `stop_cluster`) via the controller HTTP API
