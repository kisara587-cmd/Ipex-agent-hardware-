"""
Ipex — Replication Manager
replication_manager.py — Replication Decisions (Control Plane)
"""

import time
import threading
import logging
from typing import List, Dict, Optional
import observability
import cluster_manager
import queues

logger = logging.getLogger("Ipex.ReplicationManager")

class ReplicationManager:
    """Control Plane: Makes replication decisions"""

    def __init__(self):
        self.required_replicas = 2
        self._lock = threading.Lock()

    def ensure_replication(self, file_id: str) -> bool:
        """Ensure file has required replication level"""
        file_info = cluster_manager.cluster_manager.get_file_locations(file_id)
        if not file_info:
            logger.warning(f"File {file_id} not found in cluster state")
            return False

        current_replicas = 1  # primary
        active_nodes = cluster_manager.cluster_manager.get_active_nodes()

        # Count active replicas
        for replica in file_info.get("replicas", []):
            if replica in active_nodes:
                current_replicas += 1

        if current_replicas >= self.required_replicas:
            return True

        # Need more replicas
        needed = self.required_replicas - current_replicas
        self._trigger_repair(file_id, file_info, needed)
        return False

    def _trigger_repair(self, file_id: str, file_info: Dict, needed: int):
        """Trigger repair for under-replicated file"""
        active_nodes = cluster_manager.cluster_manager.get_active_nodes()

        # Find available nodes for repair
        existing_nodes = {file_info["primary"]}
        existing_nodes.update(file_info.get("replicas", []))

        available = [nid for nid in active_nodes.keys() if nid not in existing_nodes]

        if not available:
            observability.log_error("replication", "no_nodes_available", {
                "file_id": file_id,
                "needed": needed
            })
            return

        # Select best available nodes
        selected = available[:needed]

        # Enqueue replication task
        if queues.enqueue_replication(file_id, file_info["primary"], selected):
            observability.log_operation("REPLICATION_TRIGGERED", {
                "file_id": file_id,
                "needed": needed,
                "selected_nodes": selected
            })
        else:
            observability.log_error("replication", "queue_full", {
                "file_id": file_id
            })

    def check_all_replication(self):
        """Check replication for all files (background task)"""
        with self._lock:
            files = list(cluster_manager.cluster_manager.get_cluster_state()["files"].keys())

        issues_found = 0
        for file_id in files:
            if not self.ensure_replication(file_id):
                issues_found += 1

        if issues_found > 0:
            observability.log_operation("REPLICATION_CHECK", {
                "files_checked": len(files),
                "issues_found": issues_found
            })

    def set_replication_factor(self, factor: int):
        """Set required replication factor"""
        if factor < 1:
            factor = 1
        self.required_replicas = factor
        logger.info(f"Replication factor set to {factor}")

    def get_replication_status(self, file_id: str) -> Dict:
        """Get replication status for a file"""
        file_info = cluster_manager.cluster_manager.get_file_locations(file_id)
        if not file_info:
            return {"status": "not_found"}

        active_nodes = cluster_manager.cluster_manager.get_active_nodes()
        current_replicas = 1  # primary

        for replica in file_info.get("replicas", []):
            if replica in active_nodes:
                current_replicas += 1

        return {
            "file_id": file_id,
            "required": self.required_replicas,
            "current": current_replicas,
            "healthy": current_replicas >= self.required_replicas,
            "primary": file_info["primary"],
            "replicas": file_info.get("replicas", [])
        }

# Global instance
replication_manager = ReplicationManager()