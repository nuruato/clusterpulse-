"""Diagnostic support bundle exporter (inspired by Nutanix Logbay)."""

from __future__ import annotations

import json
import platform
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def export_diagnostic_bundle(
    output_dir: Path,
    data_dir: Path,
    overview: dict[str, Any],
    ncc_report: dict[str, Any],
) -> Path:
    """Package cluster telemetry, NCC report, host OS details, and node logs into a .zip bundle."""
    output_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    bundle_path = output_dir / f"clusterpulse_diag_{stamp}.zip"

    manifest = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "platform": platform.platform(),
        "python_version": platform.python_version(),
        "overall_ncc_status": ncc_report.get("overall_status"),
        "node_count": len(overview.get("nodes", [])),
    }

    with zipfile.ZipFile(bundle_path, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("manifest.json", json.dumps(manifest, indent=2))
        zf.writestr("cluster_overview.json", json.dumps(overview, indent=2))
        zf.writestr("ncc_report.json", json.dumps(ncc_report, indent=2))

        if data_dir.exists():
            for log_file in sorted(data_dir.glob("*/node.log")):
                arcname = f"logs/{log_file.parent.name}_node.log"
                zf.write(log_file, arcname=arcname)

    return bundle_path
