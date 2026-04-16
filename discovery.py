"""
Ipex — Hardware-Aware AI Agent
discovery.py — LAN Node Discovery

Solves:
- Internet dependency: zero-config LAN discovery, no internet needed
- E-waste: every machine on LAN auto-joins as a node
- Small business cost: no paid infrastructure needed
"""

import socket
import threading
import time
import json
import logging
import uuid
import requests
from datetime import datetime

import auth

log = logging.getLogger("Ipex.Discovery")

NODE_ID      = None  # Will be set in start_discovery()
MACHINE_NAME = socket.gethostname()
AGENT_PORT   = 7700
BCAST_PORT   = 7701
BCAST_EVERY  = 5
NODE_TTL     = 20

nodes = {}
known_nodes_file = "C:/IpexStorage/known_nodes.json"
known_nodes = []
_lock = threading.Lock()

def load_known_nodes():
    global known_nodes
    try:
        with open(known_nodes_file) as f:
            known_nodes = json.load(f)
    except Exception:
        known_nodes = []

def save_known_nodes():
    try:
        with open(known_nodes_file, "w") as f:
            json.dump(known_nodes, f, indent=2)
    except Exception:
        pass

def add_known_node(ip, port=7700):
    if {"ip": ip, "port": port} not in known_nodes:
        known_nodes.append({"ip": ip, "port": port})
        save_known_nodes()

def _heartbeat():
    """Send heartbeats to known nodes"""
    while True:
        for known in known_nodes:
            try:
                heartbeat_data = {
                    "type": "HEARTBEAT",
                    "node_id": NODE_ID,
                    "timestamp": time.time()
                }
                payload_json = json.dumps(heartbeat_data)
                signature = auth.sign_data(payload_json)
                full_payload = {
                    **heartbeat_data,
                    "signature": signature
                }
                requests.post(
                    f"http://{known['ip']}:{known['port']}/heartbeat",
                    json=full_payload,
                    timeout=2
                )
            except Exception:
                pass
        time.sleep(10)  # Send heartbeat every 10 seconds

def get_local_ip():
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return "127.0.0.1"

LOCAL_IP = get_local_ip()

def _broadcast():
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    payload_data = {
        "type":      "IPEX_NODE",
        "node_id":   NODE_ID,
        "name":      MACHINE_NAME,
        "ip":        LOCAL_IP,
        "port":      AGENT_PORT,
        "public_key": auth.get_public_key_pem()
    }
    payload_json = json.dumps(payload_data)
    signature = auth.sign_data(payload_json)
    full_payload = {
        **payload_data,
        "signature": signature
    }
    payload = json.dumps(full_payload).encode()
    while True:
        try:
            sock.sendto(payload, ("<broadcast>", BCAST_PORT))
        except Exception as e:
            log.error(f"Broadcast error: {e}")
        time.sleep(BCAST_EVERY)

def _listen():
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        sock.bind(("", BCAST_PORT))
    except Exception as e:
        log.error(f"Discovery bind error: {e}")
        return
    while True:
        try:
            data, _ = sock.recvfrom(2048)
            msg = json.loads(data.decode())
            if msg.get("type") != "IPEX_NODE":
                continue
            nid = msg.get("node_id")
            if not nid or nid == NODE_ID:
                continue

            # Verify signature
            payload_data = {k: v for k, v in msg.items() if k != "signature"}
            payload_json = json.dumps(payload_data, sort_keys=True)
            if not auth.verify_signature(payload_json, msg.get("signature", ""), msg.get("public_key", "")):
                log.warning(f"Invalid signature from {nid}")
                continue

            # Add to trust if not already trusted
            if not auth.is_trusted(nid):
                auth.add_trusted_node(nid, msg["public_key"])

            is_new = nid not in nodes
            with _lock:
                nodes[nid] = {
                    "node_id":   nid,
                    "name":      msg["name"],
                    "ip":        msg["ip"],
                    "port":      msg["port"],
                    "last_seen": time.time(),
                    "storage":   nodes[nid]["storage"] if nid in nodes else None,
                    "public_key": msg["public_key"]
                }
            if is_new:
                print(f"\n🟢 Node joined: {msg['name']} @ {msg['ip']}\n")
                threading.Thread(target=_fetch_storage, args=(nid,), daemon=True).start()
        except Exception as e:
            log.error(f"Listener error: {e}")

def _fetch_storage(nid):
    node = nodes.get(nid)
    if not node:
        return
    for _ in range(3):
        try:
            res = requests.get(f"http://{node['ip']}:{node['port']}/storage", timeout=3)
            if res.status_code == 200:
                with _lock:
                    if nid in nodes:
                        nodes[nid]["storage"] = res.json()
                return
        except Exception:
            pass
        time.sleep(2)

def _timeout_monitor():
    while True:
        now  = time.time()
        dead = []
        with _lock:
            dead = [nid for nid, n in nodes.items() if now - n["last_seen"] > NODE_TTL]
        for nid in dead:
            name = nodes.get(nid, {}).get("name", nid)
            with _lock:
                nodes.pop(nid, None)
            print(f"\n🔴 Node offline: {name}\n")
        time.sleep(5)

def get_nodes():
    with _lock:
        return list(nodes.values())

def get_network_storage():
    with _lock:
        total = sum(n["storage"].get("total_pooled_gb", 0) for n in nodes.values() if n.get("storage"))
        free  = sum(n["storage"].get("total_free_gb",   0) for n in nodes.values() if n.get("storage"))
    return {
        "network_total_gb": round(total, 2),
        "network_free_gb":  round(free,  2),
        "node_count":       len(nodes)
    }

def start_discovery():
    global NODE_ID
    NODE_ID = auth.get_node_id()
    
    load_known_nodes()
    threading.Thread(target=_broadcast,       daemon=True).start()
    threading.Thread(target=_listen,          daemon=True).start()
    threading.Thread(target=_timeout_monitor, daemon=True).start()
    threading.Thread(target=_heartbeat,       daemon=True).start()
    log.info(f"Discovery started | Node: {NODE_ID} | IP: {LOCAL_IP}")
    print(f"Node ID: {NODE_ID} | IP: {LOCAL_IP}")
