"""
Ipex — Observability & Metrics
observability.py — Logging, Metrics, and Monitoring
"""

import time
import json
import threading
import logging
from pathlib import Path
from collections import defaultdict, deque
from datetime import datetime, timedelta

# Setup logging
LOG_DIR = Path("C:/IpexLogs")
LOG_DIR.mkdir(exist_ok=True)

logger = logging.getLogger("Ipex.Observability")

# Metrics storage
metrics = {
    "storage_operations": defaultdict(int),
    "network_operations": defaultdict(int),
    "errors": defaultdict(int),
    "replication_events": defaultdict(int),
    "node_health": {},
    "performance": {}
}

metrics_lock = threading.Lock()

# Recent events buffer (circular)
MAX_EVENTS = 1000
recent_events = deque(maxlen=MAX_EVENTS)
events_lock = threading.Lock()

# ── Logging Functions ─────────────────────────────────────────────────────────
def log_operation(operation_type, details, level="INFO"):
    """Log an operation with structured details"""
    timestamp = datetime.now().isoformat()
    event = {
        "timestamp": timestamp,
        "type": operation_type,
        "details": details,
        "level": level
    }
    
    with events_lock:
        recent_events.append(event)
    
    message = f"{operation_type}: {json.dumps(details)}"
    
    if level == "ERROR":
        logger.error(message)
    elif level == "WARNING":
        logger.warning(message)
    else:
        logger.info(message)

def log_storage_write(filename, size_bytes, primary_node, replicas, duration_ms=None):
    """Log file write operations"""
    details = {
        "filename": filename,
        "size_bytes": size_bytes,
        "primary_node": primary_node,
        "replicas": replicas,
        "duration_ms": duration_ms
    }
    log_operation("STORAGE_WRITE", details)
    
    with metrics_lock:
        metrics["storage_operations"]["writes"] += 1
        metrics["storage_operations"]["bytes_written"] += size_bytes

def log_storage_read(filename, node_used, duration_ms=None):
    """Log file read operations"""
    details = {
        "filename": filename,
        "node_used": node_used,
        "duration_ms": duration_ms
    }
    log_operation("STORAGE_READ", details)
    
    with metrics_lock:
        metrics["storage_operations"]["reads"] += 1

def log_replication_event(filename, action, node_id, success=True):
    """Log replication operations"""
    details = {
        "filename": filename,
        "action": action,
        "node_id": node_id,
        "success": success
    }
    log_operation("REPLICATION", details)
    
    with metrics_lock:
        if success:
            metrics["replication_events"][action] += 1
        else:
            metrics["errors"]["replication_failed"] += 1

def log_node_health(node_id, status, details=None):
    """Log node health status"""
    details = details or {}
    details.update({"node_id": node_id, "status": status})
    log_operation("NODE_HEALTH", details)
    
    with metrics_lock:
        metrics["node_health"][node_id] = {
            "status": status,
            "last_seen": time.time(),
            "details": details
        }

def log_error(component, error_type, details):
    """Log errors"""
    details.update({"component": component, "error_type": error_type})
    log_operation("ERROR", details, "ERROR")
    
    with metrics_lock:
        metrics["errors"][f"{component}_{error_type}"] += 1

# ── Metrics Functions ────────────────────────────────────────────────────────
def get_metrics():
    """Get current metrics snapshot"""
    with metrics_lock:
        return dict(metrics)

def get_recent_events(limit=50):
    """Get recent events"""
    with events_lock:
        return list(recent_events)[-limit:]

def record_performance(operation, duration_ms):
    """Record performance metrics"""
    with metrics_lock:
        if operation not in metrics["performance"]:
            metrics["performance"][operation] = {
                "count": 0,
                "total_ms": 0,
                "avg_ms": 0,
                "min_ms": float('inf'),
                "max_ms": 0
            }
        
        perf = metrics["performance"][operation]
        perf["count"] += 1
        perf["total_ms"] += duration_ms
        perf["avg_ms"] = perf["total_ms"] / perf["count"]
        perf["min_ms"] = min(perf["min_ms"], duration_ms)
        perf["max_ms"] = max(perf["max_ms"], duration_ms)

# ── Health Checks ────────────────────────────────────────────────────────────
def health_check():
    """Perform system health check"""
    health = {
        "status": "healthy",
        "timestamp": datetime.now().isoformat(),
        "checks": {}
    }
    
    # Check metrics
    with metrics_lock:
        error_count = sum(metrics["errors"].values())
        health["checks"]["error_rate"] = {
            "status": "ok" if error_count < 10 else "warning",
            "value": error_count
        }
        
        replication_success = metrics["replication_events"].get("repair_success", 0)
        replication_failed = metrics["replication_events"].get("repair_failed", 0)
        total_rep = replication_success + replication_failed
        rep_rate = replication_success / total_rep if total_rep > 0 else 1.0
        health["checks"]["replication_health"] = {
            "status": "ok" if rep_rate > 0.8 else "warning",
            "value": f"{rep_rate:.2%}"
        }
    
    # Overall status
    if any(check["status"] != "ok" for check in health["checks"].values()):
        health["status"] = "degraded"
    
    return health

# ── Background Monitoring ────────────────────────────────────────────────────
def start_monitoring():
    """Start background monitoring threads"""
    threading.Thread(target=_metrics_persistence, daemon=True).start()
    threading.Thread(target=_health_monitor, daemon=True).start()

def _metrics_persistence():
    """Persist metrics to disk periodically"""
    while True:
        time.sleep(300)  # Every 5 minutes
        try:
            metrics_file = LOG_DIR / "metrics.json"
            with open(metrics_file, "w") as f:
                with metrics_lock:
                    json.dump({
                        "timestamp": datetime.now().isoformat(),
                        "metrics": dict(metrics)
                    }, f, indent=2)
        except Exception as e:
            logger.error(f"Metrics persistence failed: {e}")

def _health_monitor():
    """Monitor system health"""
    while True:
        time.sleep(60)  # Every minute
        try:
            health = health_check()
            if health["status"] != "healthy":
                log_operation("HEALTH_CHECK", health, "WARNING")
        except Exception as e:
            logger.error(f"Health check failed: {e}")

# Initialize monitoring
start_monitoring()