"""
Ipex — Control Plane
cluster_manager.py — Cluster State Management (Control Plane)
"""

import time
import json
import threading
import logging
from pathlib import Path
from typing import Dict, List, Optional
import observability
import coordinator

logger = logging.getLogger("Ipex.ClusterManager")

class ClusterManager:
    """Control Plane: Manages cluster state and decisions"""

    def __init__(self):
        self._lock = threading.Lock()
        self._state_file = Path("C:/IpexStorage/cluster_state.json")
        self._load_state()

    def _load_state(self):
        """Load cluster state from disk"""
        try:
            if self._state_file.exists():
                with open(self._state_file) as f:
                    self._state = json.load(f)
            else:
                self._state = {"nodes": {}, "files": {}, "locks": {}, "version": 0}
        except Exception as e:
            logger.warning(f"Failed to load cluster state: {e}")
            self._state = {"nodes": {}, "files": {}, "locks": {}, "version": 0}

    def get_nodes(self) -> Dict:
        """Get all active nodes"""
        with coordinator.state_lock:
            return dict(coordinator.cluster_state["nodes"])

    def get_active_nodes(self) -> Dict:
        """Get only healthy, active nodes"""
        now = time.time()
        with coordinator.state_lock:
            active = {}
            for node_id, node in coordinator.cluster_state["nodes"].items():
                last_seen = node.get("last_seen", 0)
                if now - last_seen < 60:  # 60 second timeout
                    active[node_id] = node
            return active

    def get_file_locations(self, file_id: str) -> Optional[Dict]:
        """Get location info for a file"""
        with coordinator.state_lock:
            return coordinator.cluster_state["files"].get(file_id)

    def get_leader(self) -> Optional[Dict]:
        """Get current leader node"""
        return coordinator.get_leader()

    def is_leader(self) -> bool:
        """Check if this node is leader"""
        return coordinator.is_leader()

    def select_nodes_for_file(self, file_id: str, count: int = 3) -> List[str]:
        """Select optimal nodes for file placement using sharding + scoring"""
        active_nodes = self.get_active_nodes()
        if not active_nodes:
            return []

        # Sharding: hash-based primary selection for predictability
        import hashlib
        hash_val = int(hashlib.sha256(file_id.encode()).hexdigest(), 16)
        node_ids = list(active_nodes.keys())
        primary_idx = hash_val % len(node_ids)
        primary = node_ids[primary_idx]

        # Score remaining nodes for replicas
        candidates = [(nid, self._score_node(active_nodes[nid], file_id))
                     for nid in node_ids if nid != primary]
        candidates.sort(key=lambda x: x[1], reverse=True)

        selected = [primary]
        selected.extend([nid for nid, _ in candidates[:count-1]])

        return selected[:count]

    def _score_node(self, node: Dict, file_id: str) -> float:
        """Score node for file placement"""
        score = 0.0

        # Free space (0-100 points)
        free_gb = node.get("storage", {}).get("total_free_gb", 0)
        score += min(free_gb, 100)  # Cap at 100

        # Load penalty (0-50 points)
        file_count = node.get("file_count", 0)
        score -= min(file_count * 0.1, 50)

        # Network latency simulation (0-20 points)
        # In real implementation, measure actual latency
        latency_penalty = 0
        score -= latency_penalty

        # Avoid placing on same "rack" (simulated)
        # In real implementation, check physical location
        rack_penalty = 0
        score -= rack_penalty

        return max(score, 0)  # Never negative

    def update_file_metadata(self, file_id: str, metadata: Dict):
        """Update file metadata in cluster state"""
        with coordinator.state_lock:
            coordinator.cluster_state["files"][file_id] = metadata
            coordinator.cluster_state["version"] += 1
            coordinator._save_state()

    def get_cluster_stats(self) -> Dict:
        """Get cluster statistics"""
        active_nodes = self.get_active_nodes()
        total_files = len(coordinator.cluster_state["files"])

        total_free = sum(node.get("storage", {}).get("total_free_gb", 0)
                        for node in active_nodes.values())
        total_used = sum(node.get("storage", {}).get("total_used_gb", 0)
                        for node in active_nodes.values())

        return {
            "active_nodes": len(active_nodes),
            "total_files": total_files,
            "total_free_gb": total_free,
            "total_used_gb": total_used,
            "leader": coordinator.cluster_state["leader"]
        }

# Global instance
cluster_manager = ClusterManager()