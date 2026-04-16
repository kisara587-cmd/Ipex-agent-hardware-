"""
Ipex — Hardware-Aware AI Agent
main.py — Entry Point v1.0
"""

import threading
import time
import json
import logging
import os
from pathlib import Path
from http.server import HTTPServer, BaseHTTPRequestHandler
from urllib.parse import urlparse, parse_qs
from flask import Flask, render_template_string, request, jsonify

import agent
import discovery
import storage
import roaming
import auth
import observability
import coordinator
import queues
import migration
import cluster_manager
import replication_manager
import node_manager
import file_identity
import write_pipeline
import read_strategy
import network
import storage_engine

# Enhanced logging setup
LOG_DIR = Path("C:/IpexLogs")
LOG_DIR.mkdir(exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] %(levelname)s [%(name)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[
        logging.FileHandler(LOG_DIR / "ipex.log"),
        logging.StreamHandler()
    ]
)
log = logging.getLogger("Ipex.Main")

# ── USB Callbacks ─────────────────────────────────────────────────────────────
def on_usb_connected(drive_letter):
    result = roaming.on_usb_plugged(
        drive_letter,
        discovery.nodes,
        discovery.NODE_ID,
        discovery.MACHINE_NAME
    )
    agent.log_event("ROAMING", result)

def on_usb_disconnected(drive_letter):
    agent.log_event("USB_DISCONNECTED_CLEAN", {"drive": drive_letter})

# ── API ───────────────────────────────────────────────────────────────────────
class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def _handle_heartbeat(self, heartbeat_data):
        """Process incoming heartbeat from another node"""
        sender_id = heartbeat_data.get("node_id")
        if not sender_id:
            return
        
        # Verify signature
        payload_data = {k: v for k, v in heartbeat_data.items() if k != "signature"}
        payload_json = json.dumps(payload_data, sort_keys=True)
        signature = heartbeat_data.get("signature", "")
        
        # Get sender's public key from trust store
        trusted_nodes = auth.trusted_nodes
        sender_public_key = trusted_nodes.get(sender_id, {}).get("public_key")
        
        if sender_public_key and auth.verify_signature(payload_json, signature, sender_public_key):
            # Update last seen time
            with discovery._lock:
                if sender_id in discovery.nodes:
                    discovery.nodes[sender_id]["last_seen"] = heartbeat_data.get("timestamp", time.time())
        else:
            log.warning(f"Invalid heartbeat signature from {sender_id}")

    def _authenticate_request(self):
        """Verify request signature and node identity"""
        try:
            # Get signature from headers
            signature = self.headers.get("X-Ipex-Signature", "")
            timestamp = self.headers.get("X-Ipex-Timestamp", "")
            node_id = self.headers.get("X-Ipex-Node-Id", "")
            
            if not all([signature, timestamp, node_id]):
                return False
            
            # Check timestamp (prevent replay attacks)
            request_time = int(timestamp)
            now = int(time.time())
            if abs(now - request_time) > 300:  # 5 minute window
                return False
            
            # Get node public key
            trusted_nodes = auth.trusted_nodes
            node_info = trusted_nodes.get(node_id)
            if not node_info:
                return False
            
            public_key = node_info.get("public_key")
            if not public_key:
                return False
            
            # Read request body for signature verification
            content_length = int(self.headers.get("Content-Length", 0))
            if content_length > 0:
                body = self.rfile.read(content_length)
                # Reset for handler
                import io
                self.rfile = io.BytesIO(body)
            else:
                body = b""
            
            # Create message to verify
            method = self.command
            path = self.path
            message = f"{method}{path}{timestamp}{body.decode('utf-8', errors='ignore')}"
            
            # Verify signature
            if auth.verify_signature(message, signature, public_key):
                return True
            
        except Exception as e:
            log.warning(f"Authentication error: {e}")
        
        return False

    def send_binary(self, data: bytes):
        """Send binary data response"""
        self.send_response(200)
        self.send_header("Content-Type", "application/octet-stream")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        path   = self.path.split("?")[0]
        params = parse_qs(urlparse(self.path).query)

        if path == "/status":
            self.send_json({
                **agent.state,
                "node_id":  discovery.NODE_ID,
                "hostname": discovery.MACHINE_NAME,
                "ip":       discovery.LOCAL_IP
            })
        elif path == "/drives":
            self.send_json({"drives": list(agent.state["connected_drives"].values())})
        elif path == "/events":
            n = int(params.get("n", [20])[0])
            self.send_json({"events": agent.state["events"][-n:]})
        elif path == "/nodes":
            self.send_json({"nodes": discovery.get_nodes(), "count": len(discovery.nodes)})
        elif path == "/storage":
            self.send_json(storage.summary(discovery.nodes, agent.state["connected_drives"]))
        elif path == "/files":
            # New content-based file listing
            files = file_identity.file_registry.list_files()
            self.send_json({"files": list(files.values())})
        elif path == "/file":
            file_id = params.get("id", [""])[0]
            if file_id:
                metadata = file_identity.file_registry.get_metadata(file_id)
                if metadata:
                    self.send_json(metadata)
                else:
                    self.send_json({"error": "File not found"}, 404)
            else:
                self.send_json({"error": "File ID required"}, 400)
        elif path == "/network":
            self.send_json(discovery.get_network_storage())
        elif path == "/roaming":
            drive = params.get("drive", ["F"])[0]
            self.send_json(roaming.get_status(drive))
        elif path == "/cluster":
            self.send_json(coordinator.get_cluster_state())
        elif path == "/metrics":
            self.send_json(observability.get_metrics())
        elif path == "/events":
            n = int(params.get("n", [50])[0])
            self.send_json({"events": observability.get_recent_events(n)})
        elif path == "/migrations":
            self.send_json({"migrations": migration.list_migrations()})
        elif path == "/migration":
            migration_id = params.get("id", [""])[0]
            if migration_id:
                status = migration.get_migration_status(migration_id)
                if status:
                    self.send_json(status)
                else:
                    self.send_json({"error": "Migration not found"}, 404)
            else:
                self.send_json({"error": "Migration ID required"}, 400)
        elif path == "/health":
            self.send_json({
                "status":        "ok",
                "node_id":       discovery.NODE_ID,
                "nodes_online":  len(discovery.nodes),
                "files":         len(storage.index),
                "leader":        coordinator.get_leader(),
                "is_leader":     coordinator.is_leader(),
                "private":       True,
                "internet_required": False,
                **observability.health_check()
            })
        elif path == "/heartbeat":
            # Handle incoming heartbeats
            try:
                heartbeat_data = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))))
                self._handle_heartbeat(heartbeat_data)
                self.send_json({"status": "ok"})
            except Exception as e:
                self.send_json({"error": str(e)}, 400)
        elif path == "/nodes/add":
            # Manual node addition
            ip = params.get("ip", [""])[0]
            port = int(params.get("port", [7700])[0])
            if ip:
                discovery.add_known_node(ip, port)
                self.send_json({"status": "ok", "message": f"Added {ip}:{port} to known nodes"})
            else:
                self.send_json({"error": "IP required"}, 400)
        elif path == "/topology":
            self.send_json(node_manager.node_manager.get_cluster_topology())
        elif path == "/replication":
            file_id = params.get("file_id", [""])[0]
            if file_id:
                status = replication_manager.replication_manager.get_replication_status(file_id)
                self.send_json(status)
            else:
                self.send_json({"error": "file_id required"}, 400)
        elif path == "/read":
            file_id = params.get("id", [""])[0]
            if file_id:
                data, error = read_strategy.read_strategy.read_file(file_id)
                if data:
                    self.send_binary(data)
                else:
                    self.send_json({"error": error}, 404)
            else:
                self.send_json({"error": "File ID required"}, 400)
        else:
            self.send_json({"error": "Unknown endpoint"}, 404)

    def do_POST(self):
        if not self._authenticate_request():
            self.send_json({"error": "Authentication failed"}, 401)
            return
            
        path   = self.path.split("?")[0]
        params = parse_qs(urlparse(self.path).query)
        if path == "/storage/write":
            filename = params.get("filename", ["unnamed"])[0]
            length   = int(self.headers.get("Content-Length", 0))
            data     = self.rfile.read(length)
            
            # Use new write pipeline
            result = write_pipeline.write_pipeline.write_file(data, filename, auth.get_node_id())
            self.send_json(result)
        else:
            self.send_json({"error": "Unknown endpoint"}, 404)

    def do_DELETE(self):
        if not self._authenticate_request():
            self.send_json({"error": "Authentication failed"}, 401)
            return
            
        path   = self.path.split("?")[0]
        params = parse_qs(urlparse(self.path).query)
        if path == "/storage/delete":
            filename = params.get("filename", [""])[0]
            self.send_json(storage.delete(filename, discovery.nodes))
        else:
            self.send_json({"error": "Unknown endpoint"}, 404)

# ── Web Dashboard ─────────────────────────────────────────────────────────────
web_app = Flask(__name__)

@web_app.route('/')
def dashboard():
    """Main dashboard page"""
    storage_info = storage.summary(discovery.nodes, agent.state["connected_drives"])
    nodes = discovery.get_nodes()
    files = storage.list_files()
    
    html = """
    <!DOCTYPE html>
    <html>
    <head>
        <title>Ipex — Private Local Storage</title>
        <style>
            body { font-family: Arial, sans-serif; margin: 20px; background: #f5f5f5; }
            .header { background: #2c3e50; color: white; padding: 20px; border-radius: 5px; }
            .stats { display: flex; gap: 20px; margin: 20px 0; }
            .stat { background: white; padding: 15px; border-radius: 5px; flex: 1; box-shadow: 0 2px 4px rgba(0,0,0,0.1); }
            .nodes, .files { background: white; padding: 20px; margin: 20px 0; border-radius: 5px; box-shadow: 0 2px 4px rgba(0,0,0,0.1); }
            table { width: 100%; border-collapse: collapse; }
            th, td { padding: 10px; text-align: left; border-bottom: 1px solid #ddd; }
            th { background: #f8f9fa; }
            .status-ok { color: green; }
            .status-offline { color: red; }
        </style>
    </head>
    <body>
        <div class="header">
            <h1>🔒 Ipex — Private Local Storage</h1>
            <p>Secure, distributed storage across your local network</p>
        </div>
        
        <div class="stats">
            <div class="stat">
                <h3>Storage Pool</h3>
                <p>Total: {{ "%.1f"|format(storage_info.total_pooled_gb) }} GB</p>
                <p>Free: {{ "%.1f"|format(storage_info.total_free_gb) }} GB</p>
            </div>
            <div class="stat">
                <h3>Network</h3>
                <p>Nodes Online: {{ nodes|length }}</p>
                <p>Files Stored: {{ files|length }}</p>
            </div>
            <div class="stat">
                <h3>Security</h3>
                <p>🔐 End-to-End Encrypted</p>
                <p>🔑 Signed Requests</p>
            </div>
        </div>
        
        <div class="nodes">
            <h2>Network Nodes</h2>
            <table>
                <tr><th>Node ID</th><th>Name</th><th>IP</th><th>Status</th><th>Storage</th></tr>
                {% for node in nodes %}
                <tr>
                    <td>{{ node.node_id }}</td>
                    <td>{{ node.name }}</td>
                    <td>{{ node.ip }}</td>
                    <td class="status-ok">● Online</td>
                    <td>{{ "%.1f"|format(node.storage.total_pooled_gb) if node.storage else "N/A" }} GB</td>
                </tr>
                {% endfor %}
            </table>
        </div>
        
        <div class="files">
            <h2>Stored Files</h2>
            <table>
                <tr><th>Filename</th><th>Size</th><th>Version</th><th>Primary Node</th><th>Replicas</th></tr>
                {% for file in files %}
                <tr>
                    <td>{{ file.filename }}</td>
                    <td>{{ "%.1f"|format(file.original_size_kb) }} KB</td>
                    <td>{{ file.version }}</td>
                    <td>{{ file.node }}</td>
                    <td>{{ file.replicas|length }}</td>
                </tr>
                {% endfor %}
            </table>
        </div>
    </body>
    </html>
    """
    return render_template_string(html, storage_info=storage_info, nodes=nodes, files=files)

# ── Main ──────────────────────────────────────────────────────────────────────
def main():
    print("""
╔══════════════════════════════════════╗
║        Ipex  —  Agent v1.0           ║
║      Hardware-Aware AI Agent         ║
╚══════════════════════════════════════╝
    """)

    auth.init()
    storage.init()
    discovery.start_discovery()

    agent.on_connected_cb    = on_usb_connected
    agent.on_disconnected_cb = on_usb_disconnected
    agent.start_usb_monitor()

    server = HTTPServer(("0.0.0.0", 7700), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    
    # Start web dashboard on port 8080
    threading.Thread(target=lambda: web_app.run(host="0.0.0.0", port=8080, debug=False), daemon=True).start()

    print("Agent live → http://localhost:7700")
    print("Dashboard → http://localhost:8080")
    print("\nEndpoints:")
    print("  /status   /storage  /nodes")
    print("  /files    /events   /health")
    print("  /drives   /network  /roaming\n")

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nAgent stopped.")

if __name__ == "__main__":
    main()
