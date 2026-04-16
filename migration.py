"""
Ipex — Controlled Migration System
migration.py — Safe file migration with copy-verify-switch
"""

import time
import threading
import logging
from pathlib import Path
from enum import Enum
import observability
import storage
import discovery

logger = logging.getLogger("Ipex.Migration")

class MigrationStatus(Enum):
    PENDING = "pending"
    COPYING = "copying"
    VERIFYING = "verifying"
    SWITCHING = "switching"
    COMPLETED = "completed"
    FAILED = "failed"

# Active migrations
migrations = {}
migration_lock = threading.Lock()

# ── Migration Jobs ──────────────────────────────────────────────────────────
class MigrationJob:
    def __init__(self, migration_id, file_path, from_node, to_node):
        self.id = migration_id
        self.file_path = file_path
        self.from_node = from_node
        self.to_node = to_node
        self.status = MigrationStatus.PENDING
        self.progress = 0
        self.created = time.time()
        self.started = None
        self.completed = None
        self.error = None

def create_migration(file_path, from_node, to_node):
    """Create a new migration job"""
    migration_id = f"{file_path}_{from_node}_{to_node}_{int(time.time())}"
    
    job = MigrationJob(migration_id, file_path, from_node, to_node)
    
    with migration_lock:
        migrations[migration_id] = job
    
    observability.log_operation("MIGRATION_CREATED", {
        "migration_id": migration_id,
        "file": file_path,
        "from": from_node,
        "to": to_node
    })
    
    # Start migration in background
    threading.Thread(target=_execute_migration, args=(job,), daemon=True).start()
    
    return migration_id

def get_migration_status(migration_id):
    """Get status of a migration"""
    with migration_lock:
        job = migrations.get(migration_id)
        if job:
            return {
                "id": job.id,
                "file": job.file_path,
                "from_node": job.from_node,
                "to_node": job.to_node,
                "status": job.status.value,
                "progress": job.progress,
                "created": job.created,
                "started": job.started,
                "completed": job.completed,
                "error": job.error
            }
    return None

def list_migrations():
    """List all migrations"""
    with migration_lock:
        return [
            {
                "id": job.id,
                "file": job.file_path,
                "status": job.status.value,
                "progress": job.progress
            }
            for job in migrations.values()
        ]

# ── Migration Execution ─────────────────────────────────────────────────────
def _execute_migration(job):
    """Execute a migration job: copy → verify → switch"""
    try:
        job.status = MigrationStatus.COPYING
        job.started = time.time()
        
        observability.log_operation("MIGRATION_STARTED", {"migration_id": job.id})
        
        # Step 1: Copy file to new node
        success = _copy_file(job)
        if not success:
            job.status = MigrationStatus.FAILED
            job.error = "Copy failed"
            return
        
        job.progress = 33
        job.status = MigrationStatus.VERIFYING
        
        # Step 2: Verify integrity
        success = _verify_file(job)
        if not success:
            job.status = MigrationStatus.FAILED
            job.error = "Verification failed"
            return
        
        job.progress = 66
        job.status = MigrationStatus.SWITCHING
        
        # Step 3: Switch primary and remove old
        success = _switch_primary(job)
        if not success:
            job.status = MigrationStatus.FAILED
            job.error = "Switch failed"
            return
        
        job.progress = 100
        job.status = MigrationStatus.COMPLETED
        job.completed = time.time()
        
        observability.log_operation("MIGRATION_COMPLETED", {
            "migration_id": job.id,
            "duration": job.completed - job.started
        })
        
    except Exception as e:
        job.status = MigrationStatus.FAILED
        job.error = str(e)
        logger.error(f"Migration {job.id} failed: {e}")
        observability.log_error("migration", "execution_failed", {
            "migration_id": job.id,
            "error": str(e)
        })

def _copy_file(job):
    """Copy file from source to destination node"""
    try:
        # Read from source
        data, error = storage.read(job.file_path, discovery.nodes)
        if error:
            logger.error(f"Failed to read {job.file_path} from {job.from_node}: {error}")
            return False
        
        # Write to destination
        nodes = {job.to_node: discovery.nodes.get(job.to_node)}
        result = storage.write(job.file_path, data, nodes, job.to_node)
        
        return result.get("status") == "ok"
        
    except Exception as e:
        logger.error(f"Copy failed for {job.id}: {e}")
        return False

def _verify_file(job):
    """Verify file integrity on new node"""
    try:
        # Read from both nodes and compare
        old_data, old_error = storage.read(job.file_path, {job.from_node: discovery.nodes.get(job.from_node)})
        new_data, new_error = storage.read(job.file_path, {job.to_node: discovery.nodes.get(job.to_node)})
        
        if old_error or new_error:
            logger.error(f"Verification read failed: old={old_error}, new={new_error}")
            return False
        
        # Compare data
        if old_data != new_data:
            logger.error(f"Data mismatch during verification for {job.id}")
            return False
        
        return True
        
    except Exception as e:
        logger.error(f"Verification failed for {job.id}: {e}")
        return False

def _switch_primary(job):
    """Switch primary node and clean up old replica"""
    try:
        # Update cluster state
        import coordinator
        coordinator.update_file_location(job.file_path, job.to_node, [])  # No replicas for now
        
        # Update local index
        with storage._lock:
            if job.file_path in storage.index:
                entry = storage.index[job.file_path]
                entry["node_id"] = job.to_node
                # Remove old primary if it was local
                if job.from_node == "LOCAL":
                    old_path = Path(entry.get("path", ""))
                    if old_path.exists():
                        old_path.unlink()
                storage._save_index()
        
        # Remove old replica from other nodes
        _cleanup_old_replicas(job)
        
        return True
        
    except Exception as e:
        logger.error(f"Switch failed for {job.id}: {e}")
        return False

def _cleanup_old_replicas(job):
    """Clean up old replicas after successful migration"""
    try:
        # Find and delete old replicas
        with storage._lock:
            entry = storage.index.get(job.file_path)
            if entry and job.from_node in entry.get("replicas", []):
                entry["replicas"].remove(job.from_node)
                storage._save_index()
        
        # Delete from old node if it's remote
        if job.from_node != "LOCAL":
            node = discovery.nodes.get(job.from_node)
            if node:
                try:
                    import requests
                    requests.delete(
                        f"http://{node['ip']}:{node['port']}/storage/delete",
                        params={"filename": f"__replica__{job.file_path}"},
                        timeout=5
                    )
                except Exception as e:
                    logger.warning(f"Failed to cleanup replica on {job.from_node}: {e}")
                    
    except Exception as e:
        logger.error(f"Cleanup failed for {job.id}: {e}")

# ── Migration Triggers ──────────────────────────────────────────────────────
def migrate_file_for_load_balance(filename):
    """Migrate a file to balance load"""
    import coordinator
    
    with storage._lock:
        entry = storage.index.get(filename)
        if not entry:
            return None
    
    current_primary = entry["node_id"]
    
    # Find better node
    nodes = discovery.nodes
    better_node = coordinator.assign_primary_node(filename, nodes)
    
    if better_node != current_primary:
        return create_migration(filename, current_primary, better_node)
    
    return None

def migrate_file_for_node_failure(filename, failed_node):
    """Migrate file away from failed node"""
    import coordinator
    
    with storage._lock:
        entry = storage.index.get(filename)
        if not entry or entry["node_id"] != failed_node:
            return None
    
    # Find new primary
    nodes = {k: v for k, v in discovery.nodes.items() if k != failed_node}
    new_primary = coordinator.assign_primary_node(filename, nodes)
    
    if new_primary:
        return create_migration(filename, failed_node, new_primary)
    
    return None

# ── Background Maintenance ──────────────────────────────────────────────────
def start_migration_maintenance():
    """Start background migration maintenance"""
    threading.Thread(target=_migration_cleanup, daemon=True).start()

def _migration_cleanup():
    """Clean up old completed/failed migrations"""
    while True:
        time.sleep(3600)  # Check every hour
        try:
            with migration_lock:
                to_remove = []
                now = time.time()
                
                for job_id, job in migrations.items():
                    # Remove completed migrations older than 1 hour
                    if (job.status in [MigrationStatus.COMPLETED, MigrationStatus.FAILED] and 
                        job.completed and now - job.completed > 3600):
                        to_remove.append(job_id)
                
                for job_id in to_remove:
                    del migrations[job_id]
                    
                if to_remove:
                    logger.info(f"Cleaned up {len(to_remove)} old migrations")
                    
        except Exception as e:
            logger.error(f"Migration cleanup error: {e}")

# Initialize
start_migration_maintenance()