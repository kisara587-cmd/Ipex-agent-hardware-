"""
Ipex — Hardware-Aware AI Agent
agent.py — USB Detection + State Manager

Solves:
- Storage poverty: every USB adds to the free storage pool
- E-waste: any old device with a USB port contributes storage
- Internet dependency: pure LAN, zero internet required
"""

import ctypes
import string
import shutil
import logging
import threading
import time
from datetime import datetime

log = logging.getLogger("Ipex.Core")

state = {
    "status":           "running",
    "connected_drives": {},
    "events":           [],
    "started":          datetime.now().isoformat()
}
state_lock = threading.Lock()

def log_event(event_type, data):
    with state_lock:
        state["events"].append({
            "time": datetime.now().strftime("%H:%M:%S"),
            "type": event_type,
            "data": data
        })
        if len(state["events"]) > 200:
            state["events"] = state["events"][-200:]
    log.info(f"[{event_type}] {data}")

def get_drive_info(letter):
    try:
        total, used, free = shutil.disk_usage(f"{letter}:\\")
        return {
            "drive":    letter,
            "total_gb": round(total / (1024**3), 2),
            "used_gb":  round(used  / (1024**3), 2),
            "free_gb":  round(free  / (1024**3), 2)
        }
    except Exception:
        return {"drive": letter, "total_gb": 0, "used_gb": 0, "free_gb": 0}

def get_removable_drives():
    drives = set()
    try:
        bitmask = ctypes.windll.kernel32.GetLogicalDrives()
        for letter in string.ascii_uppercase:
            if bitmask & 1:
                if ctypes.windll.kernel32.GetDriveTypeW(f"{letter}:\\") == 2:
                    drives.add(letter)
            bitmask >>= 1
    except Exception as e:
        log.error(f"Drive scan error: {e}")
    return drives

on_connected_cb    = None
on_disconnected_cb = None

def usb_monitor():
    log.info("USB monitor active — polling every second")
    known = set()
    while True:
        try:
            current = get_removable_drives()
            for d in current - known:
                info = get_drive_info(d)
                with state_lock:
                    state["connected_drives"][d] = info
                log_event("USB_CONNECTED", info)
                print(f"\n✅ USB Connected: {d}:\\ — {info['free_gb']} GB free\n")
                if on_connected_cb:
                    threading.Thread(target=on_connected_cb, args=(d,), daemon=True).start()
            for d in known - current:
                with state_lock:
                    state["connected_drives"].pop(d, None)
                log_event("USB_DISCONNECTED", {"drive": d})
                print(f"\n⛔ USB Disconnected: {d}:\\\n")
                if on_disconnected_cb:
                    threading.Thread(target=on_disconnected_cb, args=(d,), daemon=True).start()
            known = current
            time.sleep(1)
        except Exception as e:
            log.error(f"USB monitor error: {e}")
            time.sleep(2)

def start_usb_monitor():
    threading.Thread(target=usb_monitor, daemon=True).start()
