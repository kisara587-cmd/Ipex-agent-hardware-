"""
Ipex — Test Suite
tests/ — Testing Strategy for Reliability
"""

import unittest
import time
import tempfile
from pathlib import Path
import sys
import os

# Add parent directory to path for imports
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import file_identity
import storage_engine
import write_pipeline
import read_strategy
import cluster_manager
import network

class TestFileIdentity(unittest.TestCase):
    """Test content-based file identity"""

    def test_generate_id(self):
        data = b"Hello, World!"
        file_id = file_identity.file_identity.generate_id(data)
        self.assertEqual(len(file_id), 64)  # SHA-256 hex length
        self.assertRegex(file_id, r'^[a-f0-9]+$')

    def test_id_consistency(self):
        data = b"Test data"
        id1 = file_identity.file_identity.generate_id(data)
        id2 = file_identity.file_identity.generate_id(data)
        self.assertEqual(id1, id2)

    def test_different_data_different_ids(self):
        id1 = file_identity.file_identity.generate_id(b"data1")
        id2 = file_identity.file_identity.generate_id(b"data2")
        self.assertNotEqual(id1, id2)

    def test_verify_integrity(self):
        data = b"integrity test"
        file_id = file_identity.file_identity.generate_id(data)
        self.assertTrue(file_identity.file_identity.verify_integrity(data, file_id))
        self.assertFalse(file_identity.file_identity.verify_integrity(b"wrong data", file_id))

class TestStorageEngine(unittest.TestCase):
    """Test storage engine abstraction"""

    def setUp(self):
        # Use memory storage for testing
        self.engine = storage_engine.MemoryStorage()

    def test_store_and_read(self):
        file_id = "test_file"
        data = b"test data content"

        # Store
        self.assertTrue(self.engine.store(file_id, data))

        # Read
        read_data = self.engine.read(file_id)
        self.assertEqual(read_data, data)

    def test_exists(self):
        file_id = "exists_test"
        self.assertFalse(self.engine.exists(file_id))

        self.engine.store(file_id, b"data")
        self.assertTrue(self.engine.exists(file_id))

    def test_delete(self):
        file_id = "delete_test"
        self.engine.store(file_id, b"data")
        self.assertTrue(self.engine.exists(file_id))

        self.assertTrue(self.engine.delete(file_id))
        self.assertFalse(self.engine.exists(file_id))

    def test_list_files(self):
        files = ["file1", "file2", "file3"]
        for f in files:
            self.engine.store(f, b"data")

        listed = self.engine.list_files()
        self.assertEqual(len(listed), 3)
        for f in files:
            self.assertIn(f, listed)

class TestNetworkLayer(unittest.TestCase):
    """Test network layer (mocked)"""

    def setUp(self):
        self.network = network.NetworkLayer()

    def test_network_error_handling(self):
        # Test with invalid node
        invalid_node = {"ip": "192.0.2.1", "port": 1234}  # TEST-NET-1

        result = self.network.ping_node(invalid_node)
        self.assertFalse(result["reachable"])
        self.assertIn("error", result)

class TestClusterManager(unittest.TestCase):
    """Test cluster management"""

    def setUp(self):
        self.cm = cluster_manager.ClusterManager()

    def test_select_nodes_for_file(self):
        # Create a fresh instance for testing
        cm = cluster_manager.ClusterManager()
        
        # Mock some nodes
        mock_nodes = {
            "node1": {"node_id": "node1", "storage": {"total_free_gb": 100}},
            "node2": {"node_id": "node2", "storage": {"total_free_gb": 50}},
            "node3": {"node_id": "node3", "storage": {"total_free_gb": 200}}
        }

        # Temporarily replace the nodes
        original_state = cm._state
        cm._state = {"nodes": mock_nodes}

        selected = cm.select_nodes_for_file("test_file", 2)
        self.assertEqual(len(selected), 2)
        # Should select based on scoring algorithm

        # Restore
        cm._state = original_state

class TestWritePipeline(unittest.TestCase):
    """Test write pipeline (integration test)"""

    def setUp(self):
        self.pipeline = write_pipeline.WritePipeline()

    def test_write_pipeline_structure(self):
        # Test that pipeline has required methods
        self.assertTrue(hasattr(self.pipeline, 'write_file'))
        self.assertTrue(hasattr(self.pipeline, '_write_to_primary'))
        self.assertTrue(hasattr(self.pipeline, '_replicate_to_nodes'))

class TestReadStrategy(unittest.TestCase):
    """Test read strategy"""

    def setUp(self):
        self.strategy = read_strategy.ReadStrategy()

    def test_score_nodes(self):
        nodes = ["node1", "node2"]
        scored = self.strategy._score_nodes(nodes)

        self.assertEqual(len(scored), 2)
        for node_id, score in scored:
            self.assertIsInstance(score, float)
            self.assertGreaterEqual(score, 0)

class TestFailureScenarios(unittest.TestCase):
    """Test failure handling and recovery"""

    def test_node_failure_simulation(self):
        # This would test node failure handling
        # For now, just test the structure exists
        import node_manager
        nm = node_manager.NodeManager()

        # Test health check structure
        health = nm.get_node_health("nonexistent")
        self.assertEqual(health["status"], "unknown")

class TestPerformance(unittest.TestCase):
    """Test performance characteristics"""

    def test_file_identity_performance(self):
        import time

        # Test ID generation performance
        data = b"x" * 1024 * 1024  # 1MB

        start = time.time()
        file_id = file_identity.file_identity.generate_id(data)
        duration = time.time() - start

        # Should be fast (< 1 second for 1MB)
        self.assertLess(duration, 1.0)
        self.assertEqual(len(file_id), 64)

def run_tests():
    """Run all tests"""
    unittest.main(verbosity=2)

if __name__ == "__main__":
    run_tests()