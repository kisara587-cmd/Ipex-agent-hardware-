"""
Ipex — Write Pipeline
write_pipeline.py — Structured, Safe Write Operations
"""

import time
import logging
from typing import Dict, List, Optional, Tuple
import observability
import cluster_manager
import replication_manager
import file_identity
import storage
import queues

logger = logging.getLogger("Ipex.WritePipeline")

class WritePipeline:
    """Structured write pipeline with safety guarantees"""

    def __init__(self):
        self.max_retries = 3
        self.retry_backoff_base = 2  # seconds

    def write_file(self, data: bytes, original_name: str, node_id: str = None) -> Dict:
        """
        Execute structured write pipeline:
        1. Generate file ID from content
        2. Check for duplicates
        3. Select nodes
        4. Acquire locks
        5. Write to primary
        6. Replicate to others
        7. Verify integrity
        8. Commit metadata
        """
        start_time = time.time()

        try:
            # Step 1: Generate content-based ID
            file_id = file_identity.file_identity.generate_id(data)

            observability.log_operation("WRITE_STARTED", {
                "file_id": file_id,
                "original_name": original_name,
                "size": len(data)
            })

            # Step 2: Check for duplicates
            existing = cluster_manager.cluster_manager.get_file_locations(file_id)
            if existing:
                return {
                    "status": "duplicate",
                    "file_id": file_id,
                    "message": "File already exists"
                }

            # Step 3: Select nodes (sharding + scoring)
            selected_nodes = cluster_manager.cluster_manager.select_nodes_for_file(file_id, 3)
            if len(selected_nodes) < 1:
                return {"status": "error", "reason": "No nodes available"}

            primary_node = selected_nodes[0]
            replica_nodes = selected_nodes[1:]

            # Step 4: Acquire lock
            locked, lock_error = cluster_manager.acquire_lock(file_id, node_id or "system")
            if not locked:
                return {"status": "error", "reason": f"Lock failed: {lock_error}"}

            try:
                # Step 5: Write to primary with retry
                primary_success = self._write_to_primary(primary_node, file_id, data)
                if not primary_success:
                    return {"status": "error", "reason": "Primary write failed"}

                # Step 6: Replicate to replicas
                replication_success = self._replicate_to_nodes(file_id, primary_node, replica_nodes, data)
                if not replication_success:
                    logger.warning(f"Replication incomplete for {file_id}")

                # Step 7: Verify integrity
                verification_ok = self._verify_write_integrity(file_id, data, primary_node, replica_nodes)
                if not verification_ok:
                    return {"status": "error", "reason": "Integrity verification failed"}

                # Step 8: Commit metadata
                metadata = file_identity.file_identity.create_metadata(
                    file_id, original_name, data, primary_node, replica_nodes
                )
                cluster_manager.cluster_manager.update_file_metadata(file_id, metadata)
                file_identity.file_registry.register_file(file_id, metadata)

                duration = time.time() - start_time
                observability.record_performance("write_pipeline", duration * 1000)

                observability.log_operation("WRITE_COMPLETED", {
                    "file_id": file_id,
                    "primary": primary_node,
                    "replicas": replica_nodes,
                    "duration_ms": duration * 1000
                })

                return {
                    "status": "success",
                    "file_id": file_id,
                    "primary_node": primary_node,
                    "replica_nodes": replica_nodes,
                    "size": len(data)
                }

            finally:
                # Always release lock
                cluster_manager.release_lock(file_id, node_id or "system")

        except Exception as e:
            duration = time.time() - start_time
            observability.log_error("write_pipeline", "exception", {
                "original_name": original_name,
                "error": str(e),
                "duration_ms": duration * 1000
            })
            return {"status": "error", "reason": str(e)}

    def _write_to_primary(self, primary_node: str, file_id: str, data: bytes) -> bool:
        """Write to primary node with retry logic"""
        for attempt in range(self.max_retries):
            try:
                # Use existing storage write logic
                nodes = {primary_node: {"node_id": primary_node}}  # Mock node info
                result = storage.write(file_id, data, nodes, primary_node)

                if result.get("status") == "ok":
                    return True

            except Exception as e:
                logger.warning(f"Primary write attempt {attempt + 1} failed: {e}")

            if attempt < self.max_retries - 1:
                sleep_time = self.retry_backoff_base ** attempt
                time.sleep(sleep_time)

        return False

    def _replicate_to_nodes(self, file_id: str, primary_node: str,
                           replica_nodes: List[str], data: bytes) -> bool:
        """Replicate to replica nodes"""
        if not replica_nodes:
            return True

        # Enqueue replication tasks
        success_count = 0
        for replica_node in replica_nodes:
            if queues.enqueue_replication(file_id, primary_node, [replica_node]):
                success_count += 1
            else:
                logger.warning(f"Failed to enqueue replication to {replica_node}")

        # Consider it successful if we enqueued at least one replica
        return success_count > 0

    def _verify_write_integrity(self, file_id: str, original_data: bytes,
                               primary_node: str, replica_nodes: List[str]) -> bool:
        """Verify integrity of write operation"""
        expected_hash = file_identity.file_identity.generate_id(original_data)

        # Verify primary
        primary_ok = self._verify_node_has_file(primary_node, file_id, expected_hash)
        if not primary_ok:
            logger.error(f"Primary integrity check failed for {file_id}")
            return False

        # Verify at least one replica (others may still be replicating)
        replica_ok = False
        for replica in replica_nodes:
            if self._verify_node_has_file(replica, file_id, expected_hash):
                replica_ok = True
                break

        if not replica_ok and replica_nodes:
            logger.warning(f"No replica integrity check passed for {file_id}")

        return primary_ok  # Primary is most critical

    def _verify_node_has_file(self, node_id: str, file_id: str, expected_hash: str) -> bool:
        """Verify a specific node has the file with correct hash"""
        try:
            # Read file from node
            data, error = storage.read(file_id, {node_id: {"node_id": node_id}})
            if error:
                return False

            # Verify hash
            return file_identity.file_identity.verify_integrity(data, expected_hash)

        except Exception as e:
            logger.warning(f"Integrity check failed for {node_id}:{file_id}: {e}")
            return False

# Global instance
write_pipeline = WritePipeline()