import logging
import os
import shutil
from datetime import datetime
from typing import Dict

logger = logging.getLogger(__name__)


def check_disk_usage(path: str = ".") -> Dict:
    try:
        total, used, free = shutil.disk_usage(path)
        pct_used = (used / total) * 100
        status = "ok"
        if pct_used > 90:
            status = "error"
        elif pct_used > 75:
            status = "warn"
        return {
            "path": os.path.abspath(path),
            "total_gb": round(total / (1024**3), 2),
            "used_gb": round(used / (1024**3), 2),
            "free_gb": round(free / (1024**3), 2),
            "pct_used": round(pct_used, 2),
            "status": status,
        }
    except Exception as e:
        return {"path": path, "status": "error", "detail": str(e)}


def check_file_sizes(directories: list) -> list:
    results = []
    for d in directories:
        if not os.path.isdir(d):
            results.append({"path": d, "status": "warn", "detail": "not found"})
            continue
        total_size = 0
        try:
            for dirpath, _, filenames in os.walk(d):
                for f in filenames:
                    fp = os.path.join(dirpath, f)
                    try:
                        total_size += os.path.getsize(fp)
                    except OSError:
                        pass
            results.append({
                "path": d,
                "size_mb": round(total_size / (1024**2), 2),
                "status": "ok",
            })
        except Exception as e:
            results.append({"path": d, "status": "error", "detail": str(e)})
    return results


def check_checkpoints(checkpoints_dir: str = "checkpoints") -> Dict:
    if not os.path.isdir(checkpoints_dir):
        return {
            "path": checkpoints_dir, "exists": False,
            "status": "warn", "detail": "directory missing",
        }
    count = sum(len(files) for _, _, files in os.walk(checkpoints_dir))
    return {
        "path": checkpoints_dir, "exists": True,
        "file_count": count, "status": "ok",
    }


def run_system_checks() -> Dict:
    disk = check_disk_usage()
    sizes = check_file_sizes(["logs", "ml/chroma_db", "checkpoints"])
    cp = check_checkpoints()
    return {
        "timestamp": str(datetime.utcnow()),
        "disk": disk,
        "directories": sizes,
        "checkpoints": cp,
        "overall_status": "ok" if all(
            c.get("status") in ("ok", None) for c in [disk] + sizes + [cp]
        ) else "warn",
    }
