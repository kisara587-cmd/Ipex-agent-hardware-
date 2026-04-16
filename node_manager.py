"""
Ipex — Node Manager
node_manager.py — Node Health and Management (Control Plane)
"""

import time
import threading
import logging
from typing import Dict, List
import observability
import discovery

logger = logging.getLogger("Ipex.NodeManager")

class NodeManager:
    """Control Plane: Manages node health and lifecycle"""

    def __init__(self):
        self.node_timeout = 60  # seconds
        self.health_check_interval = 30  # seconds
        self._lock = threading.Lock()
        self._start_health_monitor()

    def get_node_health(self, node_id: str) -> Dict:
        """Get health status of a node"""
        with discovery._lock:
            node = discovery.nodes.get(node_id)
            if not node:
                return {"status": "unknown", "node_id": node_id}

        now = time.time()
        last_seen = node.get("last_seen", 0)
        age = now - last_seen

        if age > self.node_timeout:
            status = "offline"
        elif age > self.node_timeout / 2:
            status = "degraded"
        else:
            status = "healthy"

        return {
            "node_id": node_id,
            "status": status,
            "last_seen": last_seen,
            "age_seconds": age,
            "ip": node.get("ip"),
            "port": node.get("port"),
            "storage": node.get("storage", {})
        }

    def get_all_node_health(self) -> Dict[str, Dict]:
        """Get health status of all known nodes"""
        with discovery._lock:
            node_ids = list(discovery.nodes.keys())

        return {node_id: self.get_node_health(node_id) for node_id in node_ids}

    def is_node_healthy(self, node_id: str) -> bool:
        """Check if node is healthy"""
        health = self.get_node_health(node_id)
        return health["status"] == "healthy"

    def get_healthy_nodes(self) -> List[str]:
        """Get list of healthy node IDs"""
        all_health = self.get_all_node_health()
        return [node_id for node_id, health in all_health.items()
                if health["status"] == "healthy"]

    def handle_node_failure(self, node_id: str):
        """Handle node failure - trigger repairs for affected files"""
        import cluster_manager
        import replication_manager

        logger.warning(f"Node {node_id} failed, checking affected files")

        # Find files that were on this node
        affected_files = []
        with cluster_manager.cluster_manager._lock:
            for file_id, file_info in cluster_manager.cluster_manager.get_cluster_state()["files"].items():
                if file_info["primary"] == node_id or node_id in file_info.get("replicas", []):
                    affected_files.append(file_id)

        # Trigger repairs
        for file_id in affected_files:
            replication_manager.replication_manager.ensure_replication(file_id)

        observability.log_operation("NODE_FAILURE_HANDLED", {
            "node_id": node_id,
            "affected_files": len(affected_files)
        })

    def _start_health_monitor(self):
        """Start background health monitoring"""
        def monitor():
            while True:
                try:
                    self._check_node_health()
                    time.sleep(self.health_check_interval)
                except Exception as e:
                    logger.error(f"Health monitor error: {e}")
                    time.sleep(self.health_check_interval)

        threading.Thread(target=monitor, daemon=True).start()

    def _check_node_health(self):
        """Check health of all nodes and handle failures"""
        all_health = self.get_all_node_health()

        for node_id, health in all_health.items():
            if health["status"] == "offline":
                # Check if we already handled this failure recently
                if not hasattr(self, '_failed_nodes'):
                    self._failed_nodes = set()

                if node_id not in self._failed_nodes:
                    self._failed_nodes.add(node_id)
                    self.handle_node_failure(node_id)

        # Clean up failed nodes set (remove nodes that are back online)
        healthy_nodes = set(self.get_healthy_nodes())
        if hasattr(self, '_failed_nodes'):
            self._failed_nodes = self._failed_nodes - healthy_nodes

    def get_cluster_topology(self) -> Dict:
        """Get cluster topology information"""
        health = self.get_all_node_health()
        healthy_count = sum(1 for h in health.values() if h["status"] == "healthy")
        degraded_count = sum(1 for h in health.values() if h["status"] == "degraded")
        offline_count = sum(1 for h in health.values() if h["status"] == "offline")

        return {
            "total_nodes": len(health),
            "healthy_nodes": healthy_count,
            "degraded_nodes": degraded_count,
            "offline_nodes": offline_count,
            "node_details": health
        }

# Global instance
node_manager = NodeManager()