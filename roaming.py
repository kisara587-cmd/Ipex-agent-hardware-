"""
Ipex — Hardware-Aware AI Agent
roaming.py — Roaming Server

Solves:
- Storage poverty:    server follows you — same storage on any machine, anywhere
- Internet dependency: rebuilds server on LAN, no internet needed
- Small business cost: no dedicated server hardware needed, any machine will do
- Privacy:            identity travels on YOUR USB, no cloud auth
"""

import json
import hashlib
import logging
import time
import threading
import requests
from pathlib import Path
from datetime import datetime

log = logging.getLogger("Ipex.Roaming")

IDENTITY_FILE = "ipex_identity.json"

# ── Identity ──────────────────────────────────────────────────────────────────
def _path(drive_letter):
    return Path(f"{drive_letter}:/") / IDENTITY_FILE

def has_identity(drive_letter):
    return _path(drive_letter).exists()

def read_identity(drive_letter):
    try:
        with open(_path(drive_letter)) as f:
            return json.load(f)
    except Exception as e:
        log.error(f"Identity read error: {e}")
        return None

def write_identity(drive_letter, node_id, machine_name, nodes):
    identity = {
        "ipex_version":  "1.0",
        "server_id":     hashlib.sha256(node_id.encode()).hexdigest()[:16].upper(),
        "created_by":    machine_name,
        "created_at":    datetime.now().isoformat(),
        "trusted_nodes": [
            {"node_id": n["node_id"], "name": n["name"],
             "ip": n["ip"], "port": n["port"]}
            for n in nodes.values()
        ]
    }
    try:
        with open(_path(drive_letter), "w") as f:
            json.dump(identity, f, indent=2)
        log.info(f"Identity written → {drive_letter}:\\ server {identity['server_id']}")
        return identity
    except Exception as e:
        log.error(f"Identity write error: {e}")
        return None

# ── Rebuild ───────────────────────────────────────────────────────────────────
def _reconnect(trusted, current_nodes):
    nid = trusted["node_id"]
    if nid in current_nodes:
        return {"node": trusted["name"], "status": "already_connected"}
    try:
        res = requests.get(
            f"http://{trusted['ip']}:{trusted['port']}/status", timeout=4
        )
        if res.status_code == 200:
            current_nodes[nid] = {
                "node_id":   nid,
                "name":      trusted["name"],
                "ip":        trusted["ip"],
                "port":      trusted["port"],
                "last_seen": time.time(),
                "storage":   None
            }
            def fetch():
                try:
                    s = requests.get(
                        f"http://{trusted['ip']}:{trusted['port']}/storage", timeout=3
                    )
                    if s.status_code == 200:
                        current_nodes[nid]["storage"] = s.json()
                except Exception:
                    pass
            threading.Thread(target=fetch, daemon=True).start()
            print(f"  ✅ Reconnected: {trusted['name']} @ {trusted['ip']}")
            return {"node": trusted["name"], "status": "reconnected"}
    except Exception:
        pass
    print(f"  🔴 Unreachable: {trusted['name']}")
    return {"node": trusted["name"], "status": "offline"}

def rebuild_server(identity, current_nodes):
    sid = identity.get("server_id", "UNKNOWN")
    log.info(f"Rebuilding server {sid}")
    print(f"\n🔄 Ipex roaming server detected — rebuilding {sid}...\n")

    results = [_reconnect(t, current_nodes) for t in identity.get("trusted_nodes", [])]
    online  = sum(1 for r in results if r["status"] in ["reconnected", "already_connected"])

    print(f"\n✅ Rebuild complete — {online}/{len(results)} nodes online\n")
    return {
        "server_id": sid,
        "results":   results,
        "online":    online,
        "total":     len(results)
    }

# ── USB Hook ──────────────────────────────────────────────────────────────────
def on_usb_plugged(drive_letter, current_nodes, node_id, machine_name):
    if has_identity(drive_letter):
        identity = read_identity(drive_letter)
        if not identity:
            return {"status": "error", "reason": "Could not read identity"}
        if identity.get("created_by") == machine_name:
            log.info("Own Ipex USB — no rebuild needed")
            return {"status": "own_usb", "server_id": identity.get("server_id")}
        else:
            result = rebuild_server(identity, current_nodes)
            return {"status": "rebuilt", **result}
    else:
        identity = write_identity(drive_letter, node_id, machine_name, current_nodes)
        if identity:
            print(f"\n💾 USB branded as Ipex device — server {identity['server_id']}\n")
            return {"status": "identity_written", "server_id": identity["server_id"]}
        return {"status": "error", "reason": "Identity write failed"}

def get_status(drive_letter):
    if has_identity(drive_letter):
        identity = read_identity(drive_letter)
        return {
            "is_ipex_usb":   True,
            "server_id":     identity.get("server_id") if identity else None,
            "created_by":    identity.get("created_by") if identity else None,
            "trusted_nodes": len(identity.get("trusted_nodes", [])) if identity else 0
        }
    return {"is_ipex_usb": False}
