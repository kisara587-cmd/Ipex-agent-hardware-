"""
Ipex — Storage Engine
storage_engine.py — Abstracted Storage Operations
"""

import os
import json
import logging
import time
from pathlib import Path
from typing import Optional, Dict, List, Any
from abc import ABC, abstractmethod
import observability

logger = logging.getLogger("Ipex.StorageEngine")

class StorageEngine(ABC):
    """Abstract storage engine interface"""

    @abstractmethod
    def store(self, file_id: str, data: bytes) -> bool:
        """Store data with given ID"""
        pass

    @abstractmethod
    def read(self, file_id: str) -> Optional[bytes]:
        """Read data by ID"""
        pass

    @abstractmethod
    def delete(self, file_id: str) -> bool:
        """Delete data by ID"""
        pass

    @abstractmethod
    def exists(self, file_id: str) -> bool:
        """Check if file exists"""
        pass

    @abstractmethod
    def list_files(self) -> List[str]:
        """List all stored file IDs"""
        pass

    @abstractmethod
    def get_stats(self) -> Dict[str, Any]:
        """Get storage statistics"""
        pass

class LocalFileStorage(StorageEngine):
    """Local filesystem storage engine"""

    def __init__(self, base_path: str = "C:/IpexStorage/data"):
        self.base_path = Path(base_path)
        self.base_path.mkdir(parents=True, exist_ok=True)
        self.metadata_file = self.base_path / "metadata.json"
        self._load_metadata()

    def _load_metadata(self):
        """Load file metadata"""
        try:
            if self.metadata_file.exists():
                with open(self.metadata_file) as f:
                    self._metadata = json.load(f)
            else:
                self._metadata = {}
        except Exception as e:
            logger.error(f"Failed to load metadata: {e}")
            self._metadata = {}

    def _save_metadata(self):
        """Save file metadata"""
        try:
            with open(self.metadata_file, "w") as f:
                json.dump(self._metadata, f, indent=2)
        except Exception as e:
            logger.error(f"Failed to save metadata: {e}")

    def _get_file_path(self, file_id: str) -> Path:
        """Get filesystem path for file ID"""
        # Simple sharding: use first 2 chars as subdirectory
        subdir = file_id[:2] if len(file_id) >= 2 else "00"
        subdir_path = self.base_path / subdir
        subdir_path.mkdir(exist_ok=True)
        return subdir_path / file_id

    def store(self, file_id: str, data: bytes) -> bool:
        """Store data locally"""
        try:
            file_path = self._get_file_path(file_id)
            with open(file_path, "wb") as f:
                f.write(data)

            # Update metadata
            self._metadata[file_id] = {
                "size": len(data),
                "path": str(file_path),
                "stored_at": time.time()
            }
            self._save_metadata()

            observability.log_operation("STORAGE_STORE", {
                "file_id": file_id,
                "size": len(data),
                "engine": "local_file"
            })

            return True

        except Exception as e:
            logger.error(f"Store failed for {file_id}: {e}")
            observability.log_error("storage_engine", "store_failed", {
                "file_id": file_id,
                "error": str(e)
            })
            return False

    def read(self, file_id: str) -> Optional[bytes]:
        """Read data locally"""
        try:
            file_path = self._get_file_path(file_id)
            if not file_path.exists():
                return None

            with open(file_path, "rb") as f:
                data = f.read()

            observability.log_operation("STORAGE_READ", {
                "file_id": file_id,
                "size": len(data),
                "engine": "local_file"
            })

            return data

        except Exception as e:
            logger.error(f"Read failed for {file_id}: {e}")
            return None

    def delete(self, file_id: str) -> bool:
        """Delete data locally"""
        try:
            file_path = self._get_file_path(file_id)
            if file_path.exists():
                file_path.unlink()

            # Update metadata
            if file_id in self._metadata:
                del self._metadata[file_id]
                self._save_metadata()

            observability.log_operation("STORAGE_DELETE", {
                "file_id": file_id,
                "engine": "local_file"
            })

            return True

        except Exception as e:
            logger.error(f"Delete failed for {file_id}: {e}")
            return False

    def exists(self, file_id: str) -> bool:
        """Check if file exists"""
        file_path = self._get_file_path(file_id)
        return file_path.exists()

    def list_files(self) -> List[str]:
        """List all stored files"""
        return list(self._metadata.keys())

    def get_stats(self) -> Dict[str, Any]:
        """Get storage statistics"""
        total_size = sum(meta.get("size", 0) for meta in self._metadata.values())
        total_files = len(self._metadata)

        return {
            "engine": "local_file",
            "total_files": total_files,
            "total_size_bytes": total_size,
            "base_path": str(self.base_path)
        }

class MemoryStorage(StorageEngine):
    """In-memory storage for testing"""

    def __init__(self):
        self._data = {}

    def store(self, file_id: str, data: bytes) -> bool:
        self._data[file_id] = data
        return True

    def read(self, file_id: str) -> Optional[bytes]:
        return self._data.get(file_id)

    def delete(self, file_id: str) -> bool:
        return self._data.pop(file_id, None) is not None

    def exists(self, file_id: str) -> bool:
        return file_id in self._data

    def list_files(self) -> List[str]:
        return list(self._data.keys())

    def get_stats(self) -> Dict[str, Any]:
        total_size = sum(len(data) for data in self._data.values())
        return {
            "engine": "memory",
            "total_files": len(self._data),
            "total_size_bytes": total_size
        }

# Global storage engine instance
storage_engine = LocalFileStorage()

# Factory for different storage backends
def create_storage_engine(engine_type: str, **kwargs) -> StorageEngine:
    """Factory for storage engines"""
    if engine_type == "local":
        return LocalFileStorage(**kwargs)
    elif engine_type == "memory":
        return MemoryStorage(**kwargs)
    else:
        raise ValueError(f"Unknown storage engine: {engine_type}")