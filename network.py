"""
Ipex — Network Layer
network.py — Abstracted Network Operations
"""

import time
import json
import logging
import requests
from typing import Dict, Any, Optional, List
import observability
import auth

logger = logging.getLogger("Ipex.Network")

class NetworkError(Exception):
    pass

class NetworkTimeout(NetworkError):
    pass

class NetworkAuthError(NetworkError):
    pass

class NetworkLayer:
    """Abstracted network operations with retry and encryption"""

    def __init__(self):
        self.default_timeout = 10  # seconds
        self.max_retries = 3
        self.retry_backoff = 2

    def send_request(self, node: Dict, endpoint: str, method: str = "GET",
                    params: Dict = None, data: bytes = None,
                    authenticated: bool = True) -> Dict:
        """
        Send authenticated request to a node
        Returns: {"status_code": int, "data": bytes or dict, "error": str or None}
        """
        url = f"http://{node['ip']}:{node['port']}{endpoint}"

        headers = {}
        if authenticated:
            headers.update(auth.create_auth_headers(method, endpoint, data or b""))

        for attempt in range(self.max_retries):
            try:
                start_time = time.time()

                if method == "GET":
                    response = requests.get(url, params=params, headers=headers,
                                          timeout=self.default_timeout)
                elif method == "POST":
                    response = requests.post(url, params=params, data=data, headers=headers,
                                           timeout=self.default_timeout)
                elif method == "DELETE":
                    response = requests.delete(url, params=params, headers=headers,
                                             timeout=self.default_timeout)
                else:
                    return {"status_code": 0, "error": f"Unsupported method: {method}"}

                duration = time.time() - start_time

                # Check for auth errors
                if response.status_code == 401:
                    raise NetworkAuthError("Authentication failed")

                # Parse response
                try:
                    if response.headers.get("content-type", "").startswith("application/json"):
                        response_data = response.json()
                    else:
                        response_data = response.content
                except:
                    response_data = response.text

                observability.record_performance("network_request", duration * 1000)

                return {
                    "status_code": response.status_code,
                    "data": response_data,
                    "error": None,
                    "duration_ms": duration * 1000
                }

            except requests.exceptions.Timeout:
                error = f"Timeout on attempt {attempt + 1}"
                logger.warning(f"{error} for {url}")
                if attempt == self.max_retries - 1:
                    raise NetworkTimeout(error)

            except requests.exceptions.RequestException as e:
                error = f"Request error on attempt {attempt + 1}: {e}"
                logger.warning(error)
                if attempt == self.max_retries - 1:
                    raise NetworkError(error)

            except NetworkAuthError:
                raise  # Don't retry auth errors

            # Exponential backoff
            if attempt < self.max_retries - 1:
                sleep_time = self.retry_backoff ** attempt
                time.sleep(sleep_time)

        return {"status_code": 0, "error": "Max retries exceeded"}

    def broadcast(self, message: Dict, nodes: List[Dict]) -> List[Dict]:
        """Broadcast message to multiple nodes"""
        results = []

        for node in nodes:
            try:
                result = self.send_request(node, "/broadcast", "POST",
                                         data=json.dumps(message).encode())
                results.append({
                    "node_id": node.get("node_id"),
                    "success": result["status_code"] == 200,
                    "response": result
                })
            except Exception as e:
                results.append({
                    "node_id": node.get("node_id"),
                    "success": False,
                    "error": str(e)
                })

        return results

    def ping_node(self, node: Dict) -> Dict:
        """Ping a node to check connectivity"""
        try:
            result = self.send_request(node, "/health", authenticated=False)
            return {
                "reachable": result["status_code"] == 200,
                "response_time_ms": result.get("duration_ms", 0),
                "error": result.get("error")
            }
        except Exception as e:
            return {
                "reachable": False,
                "error": str(e)
            }

    def measure_latency(self, node: Dict, samples: int = 3) -> float:
        """Measure average latency to node"""
        latencies = []

        for _ in range(samples):
            try:
                result = self.send_request(node, "/ping", authenticated=False)
                if result["status_code"] == 200:
                    latencies.append(result.get("duration_ms", 0))
            except:
                pass

            time.sleep(0.1)  # Small delay between pings

        if latencies:
            return sum(latencies) / len(latencies)
        return float('inf')

    def get_node_storage(self, node: Dict) -> Optional[Dict]:
        """Get storage information from node"""
        try:
            result = self.send_request(node, "/storage", authenticated=False)
            if result["status_code"] == 200:
                return result["data"]
        except Exception as e:
            logger.warning(f"Failed to get storage from {node.get('node_id')}: {e}")
        return None

    def upload_file(self, node: Dict, filename: str, data: bytes) -> bool:
        """Upload file to node"""
        try:
            result = self.send_request(node, "/storage/write", "POST",
                                     params={"filename": filename}, data=data)
            return result["status_code"] == 200
        except Exception as e:
            logger.error(f"Upload failed to {node.get('node_id')}: {e}")
            return False

    def download_file(self, node: Dict, filename: str) -> Optional[bytes]:
        """Download file from node"""
        try:
            result = self.send_request(node, "/storage/read", "GET",
                                     params={"filename": filename})
            if result["status_code"] == 200:
                return result["data"] if isinstance(result["data"], bytes) else None
        except Exception as e:
            logger.error(f"Download failed from {node.get('node_id')}: {e}")
        return None

# Global instance
network = NetworkLayer()