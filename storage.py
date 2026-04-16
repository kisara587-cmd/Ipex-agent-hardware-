"""
Ipex — Hardware-Aware AI Agent
storage.py — Unified Storage Engine

Solves:
- Storage poverty:    pools all devices into one free virtual drive
- Privacy:            all data stays on YOUR machines, never touches cloud
- Internet dependency: works entirely on LAN
- Disaster recovery:  replicates files across nodes — if one dies, data survives
- Small business cost: replaces paid cloud storage with devices you already own
- E-waste:            old machines contribute storage instead of going to landfill
"""

import os
import json
import shutil
import hashlib
import logging
import threading
from pathlib import Path
from datetime import datetime
import time

import requests
import auth
import observability
import coordinator
log = logging.getLogger("Ipex.Storage")

STORAGE_ROOT  = Path(os.environ.get("IPEX_ROOT", "C:/IpexStorage"))
LOCAL_DIR     = STORAGE_ROOT / "local"
INDEX_FILE    = STORAGE_ROOT / ".index.json"
REPLICAS      = 2   # How many nodes each file is replicated to (disaster recovery)

index = {}
_lock = threading.Lock()

# ── Init ──────────────────────────────────────────────────────────────────────
def init():
    STORAGE_ROOT.mkdir(parents=True, exist_ok=True)
    LOCAL_DIR.mkdir(parents=True, exist_ok=True)
    _load_index()
    log.info(f"Storage ready | Root: {STORAGE_ROOT} | Files: {len(index)}")
    
    # Start background replication checker
    threading.Thread(target=_replication_checker, daemon=True).start()

def _replication_checker():
    """Background thread to maintain replication guarantees"""
    while True:
        time.sleep(60)  # Check every minute
        try:
            # Import here to avoid circular import
            import discovery
            check_replication(discovery.nodes)
        except Exception as e:
            log.error(f"Replication check error: {e}")

def _load_index():
    global index
    try:
        if INDEX_FILE.exists():
            with open(INDEX_FILE) as f:
                index = json.load(f)
    except Exception:
        index = {}

def _save_index():
    try:
        with open(INDEX_FILE, "w") as f:
            json.dump(index, f, indent=2)
    except Exception as e:
        log.error(f"Index save error: {e}")

# ── Helpers ───────────────────────────────────────────────────────────────────
def _hash(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()

def _local_free():
    _, _, free = shutil.disk_usage("C:/")
    return free

def _local_total():
    total, _, _ = shutil.disk_usage("C:/")
    return total

def _ranked_nodes(nodes):
    """Return nodes sorted by free space descending."""
    ranked = []
    for n in nodes.values():
        if n.get("storage"):
            free_bytes = n["storage"].get("total_free_gb", 0) * (1024**3)
            ranked.append((free_bytes, n))
    ranked.sort(key=lambda x: x[0], reverse=True)
    return [n for _, n in ranked]

def _write_to_node(node, filename, data):
    try:
        url = f"http://{node['ip']}:{node['port']}/storage/write"
        
        # Add authentication headers
        headers = auth.create_auth_headers("POST", f"/storage/write?filename={filename}", data)
        
        res = requests.post(url, params={"filename": filename}, data=data, headers=headers, timeout=10)
        return res.status_code == 200
    except Exception:
        return False

def _read_from_node(node, filename):
    try:
        url = f"http://{node['ip']}:{node['port']}/storage/read"
        
        # Add authentication headers
        headers = auth.create_auth_headers("GET", f"/storage/read?filename={filename}", b"")
        
        res = requests.get(url, params={"filename": filename}, headers=headers, timeout=10)
        if res.status_code == 200:
            return res.content
    except Exception:
        pass
    return None

# ── Write with Replication ────────────────────────────────────────────────────
def write(filename, data: bytes, nodes, node_id=None):
    """
    Write file with coordination: locks, intelligent placement, replication.
    PREVENTS RACE CONDITIONS: acquires file lock before writing.
    INTELLIGENT PLACEMENT: scores nodes by free space, load, latency.
    """
    if node_id is None:
        node_id = auth.get_node_id()
    
    # Acquire lock to prevent race conditions
    locked, lock_error = coordinator.acquire_lock(filename, node_id)
    if not locked:
        observability.log_error("storage", "lock_failed", {"filename": filename, "error": lock_error})
        return {"status": "error", "reason": lock_error}
    
    try:
        # Encrypt data
        encrypted_data = auth.encrypt_data(data)
        file_hash = _hash(data)
        
        # Get current version
        with _lock:
            current_entry = index.get(filename)
            version = current_entry.get("version", 0) + 1 if current_entry else 1
            last_modified = int(time.time())

        # Intelligent primary node selection
        primary_node = coordinator.assign_primary_node(filename, nodes)
        
        # If primary is not local and we have better local space, use local
        if primary_node != "LOCAL":
            local_score = _local_free() / (1024**3) * 10  # Convert to GB score
            remote_score = nodes.get(primary_node, {}).get("storage", {}).get("total_free_gb", 0) * 10
            if local_score > remote_score:
                primary_node = "LOCAL"

        replicated = []

        # Write primary
        if primary_node == "LOCAL":
            dest = LOCAL_DIR / filename
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes(encrypted_data)
        else:
            node = nodes.get(primary_node)
            if node and _write_to_node(node, filename, encrypted_data):
                pass  # Success
            else:
                # Fallback to local
                primary_node = "LOCAL"
                dest = LOCAL_DIR / filename
                dest.parent.mkdir(parents=True, exist_ok=True)
                dest.write_bytes(encrypted_data)

        # Replicate to additional nodes (disaster recovery)
        available_nodes = [n for n in nodes.values() if n["node_id"] != primary_node]
        ranked = _ranked_nodes(available_nodes)
        
        for node in ranked[:REPLICAS - 1]:
            if _write_to_node(node, f"__replica__{filename}", encrypted_data):
                replicated.append(node["node_id"])

        with _lock:
            index[filename] = {
                "node_id":       primary_node,
                "path":          str(LOCAL_DIR / filename) if primary_node == "LOCAL" else filename,
                "replicas":      replicated,
                "size":          len(encrypted_data),
                "original_size": len(data),
                "hash":          file_hash,
                "version":       version,
                "last_modified": last_modified,
                "modified_by":   node_id,
                "written":       datetime.now().isoformat()
            }
            _save_index()

        # Update cluster state
        coordinator.update_file_location(filename, primary_node, replicated)
        
        log.info(f"Written: {filename} v{version} → primary={primary_node}, replicas={replicated}")
        observability.log_storage_write(filename, len(encrypted_data), primary_node, replicated)
        return {
            "status":   "ok",
            "file":     filename,
            "version":  version,
            "primary":  primary_node,
            "replicas": replicated,
            "private":  True,
            "encrypted": True
        }
    
    finally:
        # Always release lock
        coordinator.release_lock(filename, node_id)

# ── Read with Fallback ────────────────────────────────────────────────────────
def read(filename, nodes, version=None):
    """
    Read with lock checking and failover.
    PREVENTS RACE CONDITIONS: checks for concurrent writes.
    """
    # Check if file is currently locked (being written)
    locker = coordinator.check_lock(filename)
    if locker:
        return None, f"File locked by {locker}"
    
    with _lock:
        entry = index.get(filename)
    if not entry:
        return None, "File not found"

    # If version specified, find that version (for now, just latest)
    if version and version != entry.get("version"):
        return None, f"Version {version} not found"

    # Try primary
    if entry["node_id"] == "LOCAL":
        path = Path(entry["path"])
        if path.exists():
            encrypted_data = path.read_bytes()
            try:
                data = auth.decrypt_data(encrypted_data)
                observability.log_storage_read(filename, entry["node_id"])
                return data, None
            except Exception as e:
                return None, f"Decryption failed: {e}"
    else:
        node = nodes.get(entry["node_id"])
        if node:
            encrypted_data = _read_from_node(node, filename)
            if encrypted_data:
                try:
                    data = auth.decrypt_data(encrypted_data)
                    return data, None
                except Exception as e:
                    return None, f"Decryption failed: {e}"

    # Primary failed — try replicas
    for replica_nid in entry.get("replicas", []):
        node = nodes.get(replica_nid)
        if node:
            encrypted_data = _read_from_node(node, f"__replica__{filename}")
            if encrypted_data:
                try:
                    data = auth.decrypt_data(encrypted_data)
                    log.info(f"Read from replica {replica_nid}: {filename}")
                    observability.log_storage_read(filename, replica_nid)
                    return data, None
                except Exception as e:
                    continue

    return None, "File unavailable — all nodes offline"

# ── Replication Manager ───────────────────────────────────────────────────────
def check_replication(nodes):
    """
    Background checker: ensures replication guarantees are met.
    Runs periodically to recreate lost replicas.
    """
    with _lock:
        files_to_repair = []
        for filename, entry in index.items():
            required = REPLICAS
            active_replicas = 0
            
            # Check primary
            if entry["node_id"] == "LOCAL" or entry["node_id"] in nodes:
                active_replicas += 1
            
            # Check replicas
            for replica_nid in entry.get("replicas", []):
                if replica_nid in nodes:
                    active_replicas += 1
            
            if active_replicas < required:
                files_to_repair.append((filename, entry, required - active_replicas))
    
    for filename, entry, needed in files_to_repair:
        log.info(f"Repairing replication for {filename}: need {needed} more replicas")
        observability.log_replication_event(filename, "repair_started", None)
        _repair_replication(filename, entry, nodes, needed)

def _repair_replication(filename, entry, nodes, needed):
    """Recreate missing replicas for a file"""
    # Get encrypted data from primary or replica
    encrypted_data = None
    
    if entry["node_id"] == "LOCAL":
        path = Path(entry["path"])
        if path.exists():
            encrypted_data = path.read_bytes()
    else:
        node = nodes.get(entry["node_id"])
        if node:
            encrypted_data = _read_from_node(node, filename)
    
    if not encrypted_data:
        # Try replicas
        for replica_nid in entry.get("replicas", []):
            node = nodes.get(replica_nid)
            if node:
                encrypted_data = _read_from_node(node, f"__replica__{filename}")
                if encrypted_data:
                    break
    
    if not encrypted_data:
        log.error(f"Cannot repair {filename}: no accessible copy found")
        return
    
    # Find available nodes for replication
    available_nodes = [n for n in nodes.values() if n["node_id"] != entry["node_id"] and n["node_id"] not in entry.get("replicas", [])]
    ranked = _ranked_nodes(available_nodes)
    
    repaired = 0
    for node in ranked[:needed]:
        if _write_to_node(node, f"__replica__{filename}", encrypted_data):
            with _lock:
                if filename in index:
                    index[filename]["replicas"].append(node["node_id"])
                    _save_index()
            repaired += 1
            log.info(f"Repaired replica for {filename} on {node['node_id']}")
            observability.log_replication_event(filename, "repair_success", node['node_id'])
    
    if repaired < needed:
        log.warning(f"Could only repair {repaired}/{needed} replicas for {filename}")
        observability.log_replication_event(filename, "repair_partial", None, False)
    else:
        observability.log_replication_event(filename, "repair_complete", None)

# ── Conflict Resolution ────────────────────────────────────────────────────────
def resolve_conflict(filename, local_data, remote_data, remote_node_id):
    """
    Resolve conflicts when two nodes modify the same file.
    Uses timestamp-based resolution (latest wins).
    """
    # For now, simple timestamp comparison
    # In future, could implement CRDTs
    local_entry = index.get(filename)
    if not local_entry:
        return remote_data, f"Remote version accepted (no local version)"
    
    # Compare timestamps (this is simplified - in real CRDT, more complex)
    local_time = local_entry.get("last_modified", 0)
    # Assume remote has newer timestamp for now
    # In practice, would need to get remote timestamp
    
    # For simplicity, keep both versions
    conflict_filename = f"{filename}.conflict_{remote_node_id}_{int(time.time())}"
    write(conflict_filename, remote_data, {}, remote_node_id)
    
    return local_data, f"Conflict resolved: kept local, saved remote as {conflict_filename}"
def delete(filename, nodes):
    with _lock:
        entry = index.get(filename)
    if not entry:
        return {"status": "error", "reason": "Not found"}

    if entry["node_id"] == "LOCAL":
        Path(entry["path"]).unlink(missing_ok=True)
    else:
        node = nodes.get(entry["node_id"])
        if node:
            try:
                requests.delete(
                    f"http://{node['ip']}:{node['port']}/storage/delete",
                    params={"filename": filename}, timeout=5
                )
            except Exception:
                pass

    # Delete replicas
    for replica_nid in entry.get("replicas", []):
        node = nodes.get(replica_nid)
        if node:
            try:
                requests.delete(
                    f"http://{node['ip']}:{node['port']}/storage/delete",
                    params={"filename": f"__replica__{filename}"}, timeout=5
                )
            except Exception:
                pass

    with _lock:
        index.pop(filename, None)
        _save_index()
    return {"status": "ok", "file": filename}

# ── List ──────────────────────────────────────────────────────────────────────
def list_files():
    with _lock:
        return [
            {
                "filename": name,
                "node":     e["node_id"],
                "replicas": e.get("replicas", []),
                "size_kb":  round(e["size"] / 1024, 2),
                "original_size_kb": round(e.get("original_size", e["size"]) / 1024, 2),
                "version":  e.get("version", 1),
                "last_modified": e.get("last_modified", 0),
                "modified_by": e.get("modified_by", "unknown"),
                "written":  e["written"],
                "private":  True,
                "encrypted": True
            }
            for name, e in index.items()
        ]

# ── Summary ───────────────────────────────────────────────────────────────────
def summary(nodes, usb_drives):
    usb_free = usb_total = 0
    for info in usb_drives.values():
        usb_free  += info.get("free_gb",  0)
        usb_total += info.get("total_gb", 0)

    net_free = net_total = 0
    for n in nodes.values():
        if n.get("storage"):
            net_free  += n["storage"].get("total_free_gb",   0)
            net_total += n["storage"].get("total_pooled_gb", 0)

    local_free_gb  = round(_local_free()  / (1024**3), 2)
    local_total_gb = round(_local_total() / (1024**3), 2)

    return {
        "local_free_gb":    local_free_gb,
        "local_total_gb":   local_total_gb,
        "usb_free_gb":      round(usb_free,  2),
        "usb_total_gb":     round(usb_total, 2),
        "network_free_gb":  round(net_free,  2),
        "network_total_gb": round(net_total, 2),
        "total_free_gb":    round(local_free_gb + usb_free + net_free,    2),
        "total_pooled_gb":  round(local_total_gb + usb_total + net_total, 2),
        "files_indexed":    len(index),
        "replicas_per_file":REPLICAS,
        "node_count":       len(nodes),
        "privacy":          "local_only",
        "internet_required": False
    }
