Ipex — Private Local Storage System v1.0

GLOBAL PROBLEMS THIS SOLVES
──────────────────────────────────────────
1. STORAGE POVERTY
   Pools storage from every device you own.
   No subscriptions. No limits. Free forever.

2. PRIVACY VIOLATIONS
   Data stays on YOUR machines only.
   End-to-end encrypted. Signed requests.
   Security depends on your network and configuration.

3. INTERNET DEPENDENCY
   Works 100% on LAN. No internet required.
   Schools, villages, remote areas — all supported.

4. E-WASTE
   Turns old laptops and machines into storage nodes.
   Extends device life instead of landfill.

5. SMALL BUSINESS COST
   Replaces Dropbox/Google Drive/AWS S3.
   Cost: $0.

6. DISASTER RECOVERY
   Every file is replicated to 2 nodes automatically.
   Self-healing system repairs lost replicas.
   If one machine dies, your data survives.

SECURITY FEATURES
──────────────────────────────────────────
- 🔐 End-to-End Encryption: Files encrypted before storage
- 🔑 Signed Requests: All network communication authenticated
- 👥 Node Identity: Each node has unique cryptographic identity
- 🛡️ Access Control: Role-based permissions (read/write/admin)
- 💓 Heartbeat Monitoring: Automatic node health detection
- 🔄 Conflict Resolution: Version control with conflict handling
- 🏥 Self-Healing: Automatic replica repair and recovery

SETUP
──────────────────────────────────────────
pip install -r requirements.txt
python main.py

WEB DASHBOARD
──────────────────────────────────────────
Visit http://localhost:8080 for the web interface
Shows nodes, files, storage usage, and system health

API
──────────────────────────────────────────
GET  /status
GET  /storage    ← full pool across all devices
GET  /nodes      ← all machines on LAN
GET  /files      ← all indexed files + replica info
GET  /events     ← hardware event log
GET  /health
GET  /drives
GET  /network
GET  /roaming?drive=F
POST /storage/write?filename=x   (body = file bytes)
DEL  /storage/delete?filename=x
POST /heartbeat  ← node health monitoring
GET  /nodes/add?ip=x&port=y  ← manual node addition
