"""
Ipex — File Identity System
file_identity.py — Content-Based File IDs
"""

import hashlib
import json
import os
from pathlib import Path
from typing import Optional, Dict, Any
import time

class FileIdentity:
    """Content-based file identity using SHA-256"""

    @staticmethod
    def generate_id(data: bytes) -> str:
        """Generate file ID from content"""
        return hashlib.sha256(data).hexdigest()

    @staticmethod
    def generate_id_from_file(filepath: str) -> Optional[str]:
        """Generate file ID from file path"""
        try:
            with open(filepath, "rb") as f:
                return FileIdentity.generate_id(f.read())
        except Exception:
            return None

    @staticmethod
    def create_metadata(file_id: str, original_name: str, data: bytes,
                       primary_node: str, replicas: list) -> Dict[str, Any]:
        """Create file metadata"""
        return {
            "file_id": file_id,
            "original_name": original_name,
            "size": len(data),
            "hash": file_id,  # Same as file_id for verification
            "primary_node": primary_node,
            "replicas": replicas,
            "version": 1,
            "created_at": time.time(),
            "modified_at": time.time(),
            "content_type": FileIdentity._guess_content_type(original_name)
        }

    @staticmethod
    def _guess_content_type(filename: str) -> str:
        """Guess content type from filename"""
        ext = Path(filename).suffix.lower()
        content_types = {
            '.txt': 'text/plain',
            '.jpg': 'image/jpeg',
            '.jpeg': 'image/jpeg',
            '.png': 'image/png',
            '.gif': 'image/gif',
            '.pdf': 'application/pdf',
            '.mp4': 'video/mp4',
            '.avi': 'video/x-msvideo',
            '.zip': 'application/zip',
            '.json': 'application/json'
        }
        return content_types.get(ext, 'application/octet-stream')

    @staticmethod
    def verify_integrity(data: bytes, expected_hash: str) -> bool:
        """Verify data integrity against expected hash"""
        actual_hash = FileIdentity.generate_id(data)
        return actual_hash == expected_hash

class FileRegistry:
    """Registry for file metadata and aliases"""

    def __init__(self):
        self.registry_file = Path("C:/IpexStorage/file_registry.json")
        self._load_registry()

    def _load_registry(self):
        """Load file registry from disk"""
        try:
            if self.registry_file.exists():
                with open(self.registry_file) as f:
                    self._registry = json.load(f)
            else:
                self._registry = {}
        except Exception:
            self._registry = {}

    def _save_registry(self):
        """Save file registry to disk"""
        try:
            self.registry_file.parent.mkdir(parents=True, exist_ok=True)
            with open(self.registry_file, "w") as f:
                json.dump(self._registry, f, indent=2)
        except Exception as e:
            print(f"Failed to save registry: {e}")

    def register_file(self, file_id: str, metadata: Dict[str, Any]):
        """Register a file with its metadata"""
        self._registry[file_id] = metadata
        self._save_registry()

    def get_metadata(self, file_id: str) -> Optional[Dict[str, Any]]:
        """Get metadata for a file"""
        return self._registry.get(file_id)

    def add_alias(self, file_id: str, alias_name: str):
        """Add an alias name for a file"""
        if file_id in self._registry:
            if "aliases" not in self._registry[file_id]:
                self._registry[file_id]["aliases"] = []
            if alias_name not in self._registry[file_id]["aliases"]:
                self._registry[file_id]["aliases"].append(alias_name)
                self._save_registry()

    def resolve_alias(self, alias: str) -> Optional[str]:
        """Resolve an alias to a file ID"""
        for file_id, metadata in self._registry.items():
            if metadata.get("original_name") == alias:
                return file_id
            if alias in metadata.get("aliases", []):
                return file_id
        return None

    def list_files(self) -> Dict[str, Dict[str, Any]]:
        """List all registered files"""
        return dict(self._registry)

    def update_metadata(self, file_id: str, updates: Dict[str, Any]):
        """Update metadata for a file"""
        if file_id in self._registry:
            self._registry[file_id].update(updates)
            self._registry[file_id]["modified_at"] = time.time()
            self._save_registry()

# Global instances
file_identity = FileIdentity()
file_registry = FileRegistry()