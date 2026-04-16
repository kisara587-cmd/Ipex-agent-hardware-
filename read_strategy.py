"""
Ipex — Read Strategy
read_strategy.py — Smart Read Routing and Optimization
"""

import time
import random
import logging
from typing import Dict, List, Optional, Tuple
import observability
import cluster_manager
import node_manager
import storage

logger = logging.getLogger("Ipex.ReadStrategy")

class ReadStrategy:
    """Smart read routing with performance optimization"""

    def __init__(self):
        self.latency_cache = {}  # node_id -> avg_latency_ms
        self.load_cache = {}     # node_id -> current_load
        self.cache_ttl = 300     # 5 minutes

    def read_file(self, file_id: str) -> Tuple[Optional[bytes], Optional[str]]:
        """
        Smart read with optimal node selection:
        1. Find all nodes with the file
        2. Score nodes by latency + load
        3. Try best node first, fallback to others
        """
        start_time = time.time()

        # Get file locations
        file_info = cluster_manager.cluster_manager.get_file_locations(file_id)
        if not file_info:
            return None, "File not found"

        # Get candidate nodes
        candidates = self._get_candidate_nodes(file_info)
        if not candidates:
            return None, "No accessible nodes"

        # Score and sort candidates
        scored_candidates = self._score_nodes(candidates)
        scored_candidates.sort(key=lambda x: x[1], reverse=True)  # Best score first

        # Try nodes in order
        for node_id, score in scored_candidates:
            try:
                data, error = self._read_from_node(node_id, file_id)
                if data is not None:
                    duration = time.time() - start_time
                    self._update_performance_metrics(node_id, duration * 1000)

                    observability.log_operation("READ_COMPLETED", {
                        "file_id": file_id,
                        "node_used": node_id,
                        "score": score,
                        "duration_ms": duration * 1000
                    })

                    return data, None

            except Exception as e:
                logger.warning(f"Read failed from {node_id}: {e}")
                observability.log_error("read_strategy", "node_read_failed", {
                    "file_id": file_id,
                    "node_id": node_id,
                    "error": str(e)
                })

        duration = time.time() - start_time
        observability.log_error("read_strategy", "all_nodes_failed", {
            "file_id": file_id,
            "candidates": len(candidates),
            "duration_ms": duration * 1000
        })

        return None, "All nodes failed"

    def _get_candidate_nodes(self, file_info: Dict) -> List[str]:
        """Get list of nodes that should have the file"""
        candidates = []

        # Primary node
        primary = file_info.get("primary")
        if primary and node_manager.node_manager.is_node_healthy(primary):
            candidates.append(primary)

        # Replica nodes
        for replica in file_info.get("replicas", []):
            if node_manager.node_manager.is_node_healthy(replica):
                candidates.append(replica)

        return candidates

    def _score_nodes(self, node_ids: List[str]) -> List[Tuple[str, float]]:
        """Score nodes for read performance"""
        scored = []

        for node_id in node_ids:
            score = 100.0  # Base score

            # Latency penalty (lower latency = higher score)
            latency = self._get_node_latency(node_id)
            if latency > 0:
                score -= min(latency / 10, 50)  # Max 50 point penalty

            # Load penalty (lower load = higher score)
            load = self._get_node_load(node_id)
            score -= min(load * 2, 30)  # Max 30 point penalty

            # Health bonus
            if node_manager.node_manager.is_node_healthy(node_id):
                score += 10

            scored.append((node_id, max(score, 0)))

        return scored

    def _get_node_latency(self, node_id: str) -> float:
        """Get cached latency for node (simulated)"""
        now = time.time()

        # Check cache
        if node_id in self.latency_cache:
            cached_time, latency = self.latency_cache[node_id]
            if now - cached_time < self.cache_ttl:
                return latency

        # Simulate latency measurement (in real system, ping or measure actual requests)
        # For now, random latency between 1-50ms
        latency = random.uniform(1, 50)

        self.latency_cache[node_id] = (now, latency)
        return latency

    def _get_node_load(self, node_id: str) -> float:
        """Get current load for node"""
        now = time.time()

        # Check cache
        if node_id in self.load_cache:
            cached_time, load = self.load_cache[node_id]
            if now - cached_time < self.cache_ttl:
                return load

        # Simulate load measurement (in real system, check active connections/CPU)
        # For now, random load between 0-10
        load = random.uniform(0, 10)

        self.load_cache[node_id] = (now, load)
        return load

    def _read_from_node(self, node_id: str, file_id: str) -> Tuple[Optional[bytes], Optional[str]]:
        """Read file from specific node with timeout"""
        # Use existing storage read logic
        nodes = {node_id: {"node_id": node_id}}
        return storage.read(file_id, nodes)

    def _update_performance_metrics(self, node_id: str, response_time_ms: float):
        """Update performance metrics after successful read"""
        # Update latency cache with moving average
        if node_id in self.latency_cache:
            _, old_latency = self.latency_cache[node_id]
            new_latency = (old_latency + response_time_ms) / 2  # Simple average
            self.latency_cache[node_id] = (time.time(), new_latency)

        observability.record_performance("read_operation", response_time_ms)

    def get_read_stats(self) -> Dict:
        """Get read performance statistics"""
        return {
            "latency_cache_size": len(self.latency_cache),
            "load_cache_size": len(self.load_cache),
            "cached_latencies": dict(self.latency_cache),
            "cached_loads": dict(self.load_cache)
        }

# Global instance
read_strategy = ReadStrategy()