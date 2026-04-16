"""
Ipex — Cluster Coordinator
coordinator.py — Leader Election and Cluster State Management
"""

import time
import json
import threading
import logging
from pathlib import Path
from datetime import datetime

import discovery
import observability

logger = logging.getLogger("Ipex.Coordinator")

# Cluster state
cluster_state = {
    "leader": None,
    "nodes": {},
    "files": {},
    "locks": {},  # file -> {"owner": node_id, "expires": timestamp}
    "version": 0
}

state_lock = threading.Lock()
STATE_FILE = Path("C:/IpexStorage/cluster_state.json")

# ── Leader Election ──────────────────────────────────────────────────────────
def elect_leader():
    """Simple leader election based on node ID ordering"""
    with discovery._lock:
        active_nodes = {
            nid: node for nid, node in discovery.nodes.items()
            if time.time() - node.get("last_seen", 0) < 30  # 30s timeout
        }
    
    if not active_nodes:
        return None
    
    # Sort by node_id (deterministic)
    sorted_nodes = sorted(active_nodes.keys())
    leader_id = sorted_nodes[0]
    
    logger.info(f"Leader elected: {leader_id}")
    observability.log_operation("LEADER_ELECTION", {"leader": leader_id, "candidates": sorted_nodes})
    
    return leader_id

def is_leader():
    """Check if this node is the current leader"""
    with state_lock:
        return cluster_state["leader"] == discovery.NODE_ID

def get_leader():
    """Get current leader node info"""
    with state_lock:
        leader_id = cluster_state["leader"]
        if leader_id and leader_id in discovery.nodes:
            return discovery.nodes[leader_id]
    return None

# ── Cluster State Management ─────────────────────────────────────────────────
def update_cluster_state():
    """Update cluster state from discovery"""
    with state_lock:
        # Update nodes
        cluster_state["nodes"] = dict(discovery.nodes)
        
        # Elect leader if needed
        current_leader = cluster_state["leader"]
        if not current_leader or current_leader not in cluster_state["nodes"]:
            cluster_state["leader"] = elect_leader()
        
        cluster_state["version"] += 1
        _save_state()
    
    observability.log_operation("CLUSTER_UPDATE", {
        "leader": cluster_state["leader"],
        "node_count": len(cluster_state["nodes"]),
        "version": cluster_state["version"]
    })

def get_cluster_state():
    """Get current cluster state"""
    with state_lock:
        return dict(cluster_state)

# ── File Locks (Race Condition Prevention) ───────────────────────────────────
def acquire_lock(filename, node_id, timeout_seconds=300):
    """Acquire a lock on a file"""
    with state_lock:
        now = time.time()
        
        # Check if file is already locked
        if filename in cluster_state["locks"]:
            lock_info = cluster_state["locks"][filename]
            if lock_info["expires"] > now and lock_info["owner"] != node_id:
                return False, "File locked by another node"
            # Lock expired or owned by same node
            del cluster_state["locks"][filename]
        
        # Acquire lock
        cluster_state["locks"][filename] = {
            "owner": node_id,
            "expires": now + timeout_seconds,
            "acquired": now
        }
        cluster_state["version"] += 1
        _save_state()
        
        observability.log_operation("LOCK_ACQUIRED", {
            "filename": filename,
            "owner": node_id,
            "timeout": timeout_seconds
        })
        
        return True, None

def release_lock(filename, node_id):
    """Release a lock on a file"""
    with state_lock:
        if filename in cluster_state["locks"]:
            lock_info = cluster_state["locks"][filename]
            if lock_info["owner"] == node_id:
                del cluster_state["locks"][filename]
                cluster_state["version"] += 1
                _save_state()
                
                observability.log_operation("LOCK_RELEASED", {
                    "filename": filename,
                    "owner": node_id
                })
                
                return True
    return False

def check_lock(filename):
    """Check if file is locked and by whom"""
    with state_lock:
        if filename in cluster_state["locks"]:
            lock_info = cluster_state["locks"][filename]
            now = time.time()
            if lock_info["expires"] > now:
                return lock_info["owner"]
            else:
                # Expired lock, clean it up
                del cluster_state["locks"][filename]
                cluster_state["version"] += 1
                _save_state()
    return None

# ── File Ownership & Primary Assignment ──────────────────────────────────────
def assign_primary_node(filename, nodes):
    """Assign primary node for a file using intelligent placement"""
    if not nodes:
        return "LOCAL"
    
    # Intelligent scoring: free_space - load - network_latency
    scored_nodes = []
    for node_id, node in nodes.items():
        score = 0
        
        # Free space (higher is better)
        free_gb = node.get("storage", {}).get("total_free_gb", 0)
        score += free_gb * 10  # Weight free space heavily
        
        # Load penalty (fewer files is better)
        file_count = node.get("file_count", 0)
        score -= file_count * 0.1
        
        # Network latency (assume local network, so minimal)
        # In advanced version, could measure actual latency
        latency_penalty = 0
        score -= latency_penalty
        
        scored_nodes.append((score, node_id))
    
    scored_nodes.sort(reverse=True)  # Highest score first
    best_node = scored_nodes[0][1]
    
    observability.log_operation("PRIMARY_ASSIGNED", {
        "filename": filename,
        "primary": best_node,
        "score": scored_nodes[0][0]
    })
    
    return best_node

def update_file_location(filename, primary_node, replicas):
    """Update file location in cluster state"""
    with state_lock:
        cluster_state["files"][filename] = {
            "primary": primary_node,
            "replicas": replicas,
            "last_updated": time.time(),
            "version": cluster_state["files"].get(filename, {}).get("version", 0) + 1
        }
        cluster_state["version"] += 1
        _save_state()

# ── Persistence ─────────────────────────────────────────────────────────────
def _save_state():
    """Save cluster state to disk"""
    try:
        with open(STATE_FILE, "w") as f:
            json.dump(cluster_state, f, indent=2)
    except Exception as e:
        logger.error(f"State save failed: {e}")

def _load_state():
    """Load cluster state from disk"""
    try:
        if STATE_FILE.exists():
            with open(STATE_FILE) as f:
                loaded = json.load(f)
                cluster_state.update(loaded)
    except Exception as e:
        logger.warning(f"State load failed, starting fresh: {e}")

# ── Background Tasks ────────────────────────────────────────────────────────
def start_coordinator():
    """Start coordinator background tasks"""
    _load_state()
    
    # Leader election and state updates
    threading.Thread(target=_leader_monitor, daemon=True).start()
    
    # Lock cleanup
    threading.Thread(target=_lock_cleanup, daemon=True).start()
    
    # Continuous integrity scanner
    threading.Thread(target=_integrity_scanner, daemon=True).start()

def _leader_monitor():
    """Monitor and update leader election"""
    while True:
        time.sleep(10)  # Check every 10 seconds
        try:
            update_cluster_state()
        except Exception as e:
            logger.error(f"Leader monitor error: {e}")

def _integrity_scanner():
    """Continuous integrity scanner - checks every 30 seconds"""
    while True:
        time.sleep(30)  # Check every 30 seconds
        try:
            _scan_integrity()
        except Exception as e:
            logger.error(f"Integrity scan error: {e}")

def _scan_integrity():
    """Scan for integrity issues and trigger repairs"""
    import storage
    import discovery
    
    with state_lock:
        files = dict(cluster_state["files"])
    
    issues_found = 0
    
    for filename, file_info in files.items():
        required = 2  # Could be configurable
        active_replicas = 1  # primary
        
        # Check if primary is accessible
        primary = file_info["primary"]
        if primary != "LOCAL":
            if primary not in cluster_state["nodes"]:
                observability.log_operation("INTEGRITY_ISSUE", {
                    "filename": filename,
                    "issue": "primary_node_missing",
                    "primary": primary
                })
                issues_found += 1
                continue
        
        # Count active replicas
        for replica in file_info.get("replicas", []):
            if replica in cluster_state["nodes"]:
                active_replicas += 1
        
        if active_replicas < required:
            observability.log_operation("INTEGRITY_ISSUE", {
                "filename": filename,
                "issue": "insufficient_replicas",
                "active": active_replicas,
                "required": required
            })
            issues_found += 1
            
            # Trigger repair
            _trigger_repair(filename, file_info, required - active_replicas)
    
    if issues_found > 0:
        observability.log_operation("INTEGRITY_SCAN", {
            "files_scanned": len(files),
            "issues_found": issues_found
        })

def _trigger_repair(filename, file_info, needed):
    """Trigger repair for a file"""
    import queues
    
    # Find available nodes for repair
    available_nodes = []
    with state_lock:
        for node_id, node in cluster_state["nodes"].items():
            if node_id != file_info["primary"] and node_id not in file_info.get("replicas", []):
                available_nodes.append(node_id)
    
    if available_nodes:
        # Enqueue replication task
        queues.enqueue_replication(filename, file_info["primary"], available_nodes[:needed])
        
        observability.log_operation("REPAIR_TRIGGERED", {
            "filename": filename,
            "needed": needed,
            "available_nodes": len(available_nodes)
        })

def _lock_cleanup():
    """Clean up expired locks"""
    while True:
        time.sleep(60)  # Check every minute
        try:
            with state_lock:
                now = time.time()
                expired = []
                for filename, lock_info in cluster_state["locks"].items():
                    if lock_info["expires"] <= now:
                        expired.append(filename)
                
                for filename in expired:
                    del cluster_state["locks"][filename]
                    observability.log_operation("LOCK_EXPIRED", {"filename": filename})
                
                if expired:
                    cluster_state["version"] += 1
                    _save_state()
        except Exception as e:
            logger.error(f"Lock cleanup error: {e}")

# Initialize
start_coordinator()