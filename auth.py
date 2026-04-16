"""
Ipex — Security Module
auth.py — Authentication and Encryption

Features:
- Node identities with RSA keypairs
- Signed requests for authentication
- End-to-end encryption for files
- Access control with permissions
"""

import json
import hashlib
import logging
import os
import time
import base64
from pathlib import Path
from cryptography.hazmat.primitives import serialization, hashes
from cryptography.hazmat.primitives.asymmetric import rsa, padding
from cryptography.hazmat.backends import default_backend
from cryptography.fernet import Fernet
import base64

log = logging.getLogger("Ipex.Auth")

# Paths
KEYS_DIR = Path("C:/IpexKeys")
PRIVATE_KEY_FILE = KEYS_DIR / "private.pem"
PUBLIC_KEY_FILE = KEYS_DIR / "public.pem"
TRUST_FILE = KEYS_DIR / "trust.json"
NETWORK_KEY_FILE = KEYS_DIR / "network.key"

# Global keys
private_key = None
public_key = None
network_key = None
trusted_nodes = {}

def init():
    """Initialize security system"""
    global private_key, public_key, network_key, trusted_nodes

    KEYS_DIR.mkdir(parents=True, exist_ok=True)

    # Load or generate keys
    if PRIVATE_KEY_FILE.exists() and PUBLIC_KEY_FILE.exists():
        private_key = load_private_key()
        public_key = load_public_key()
    else:
        private_key, public_key = generate_keypair()
        save_keys()

    # Load or generate network key for encryption
    if NETWORK_KEY_FILE.exists():
        with open(NETWORK_KEY_FILE, "rb") as f:
            network_key = f.read()
    else:
        network_key = Fernet.generate_key()
        with open(NETWORK_KEY_FILE, "wb") as f:
            f.write(network_key)

    # Load trusted nodes
    if TRUST_FILE.exists():
        with open(TRUST_FILE) as f:
            trusted_nodes = json.load(f)
    else:
        trusted_nodes = {}

    log.info("Security initialized")

def generate_keypair():
    """Generate RSA keypair"""
    private = rsa.generate_private_key(
        public_exponent=65537,
        key_size=2048,
        backend=default_backend()
    )
    public = private.public_key()
    return private, public

def save_keys():
    """Save keys to disk"""
    pem_private = private_key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption()
    )
    pem_public = public_key.public_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PublicFormat.SubjectPublicKeyInfo
    )

    with open(PRIVATE_KEY_FILE, "wb") as f:
        f.write(pem_private)
    with open(PUBLIC_KEY_FILE, "wb") as f:
        f.write(pem_public)

def load_private_key():
    """Load private key from disk"""
    with open(PRIVATE_KEY_FILE, "rb") as f:
        return serialization.load_pem_private_key(
            f.read(),
            password=None,
            backend=default_backend()
        )

def load_public_key():
    """Load public key from disk"""
    with open(PUBLIC_KEY_FILE, "rb") as f:
        return serialization.load_pem_public_key(
            f.read(),
            backend=default_backend()
        )

def get_node_id():
    """Get node ID from public key hash"""
    public_pem = public_key.public_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PublicFormat.SubjectPublicKeyInfo
    )
    return hashlib.sha256(public_pem).hexdigest()[:16].upper()

def sign_data(data):
    """Sign data with private key"""
    if isinstance(data, str):
        data = data.encode()
    signature = private_key.sign(
        data,
        padding.PSS(
            mgf=padding.MGF1(hashes.SHA256()),
            salt_length=padding.PSS.MAX_LENGTH
        ),
        hashes.SHA256()
    )
    return base64.b64encode(signature).decode()

def verify_signature(data, signature_b64, public_key_pem):
    """Verify signature with public key"""
    try:
        public_key = serialization.load_pem_public_key(
            public_key_pem.encode(),
            backend=default_backend()
        )
        signature = base64.b64decode(signature_b64)
        if isinstance(data, str):
            data = data.encode()
        public_key.verify(
            signature,
            data,
            padding.PSS(
                mgf=padding.MGF1(hashes.SHA256()),
                salt_length=padding.PSS.MAX_LENGTH
            ),
            hashes.SHA256()
        )
        return True
    except Exception:
        return False

def encrypt_data(data):
    """Encrypt data with network key"""
    f = Fernet(network_key)
    return f.encrypt(data)

def decrypt_data(encrypted_data):
    """Decrypt data with network key"""
    f = Fernet(network_key)
    return f.decrypt(encrypted_data)

def add_trusted_node(node_id, public_key_pem, permissions=None):
    """Add a node to trust store"""
    if permissions is None:
        permissions = ["read", "write"]
    trusted_nodes[node_id] = {
        "public_key": public_key_pem,
        "permissions": permissions,
        "approved": True
    }
    save_trust_store()

def save_trust_store():
    """Save trust store to disk"""
    with open(TRUST_FILE, "w") as f:
        json.dump(trusted_nodes, f, indent=2)

def is_trusted(node_id):
    """Check if node is trusted"""
    return node_id in trusted_nodes and trusted_nodes[node_id].get("approved", False)

def has_permission(node_id, permission):
    """Check if node has permission"""
    if not is_trusted(node_id):
        return False
    return permission in trusted_nodes[node_id].get("permissions", [])

def get_public_key_pem():
    """Get public key as PEM string"""
    return public_key.public_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PublicFormat.SubjectPublicKeyInfo
    ).decode()

def get_trusted_nodes():
    """Get list of trusted nodes"""
    return list(trusted_nodes.keys())

def create_auth_headers(method, path, body=b""):
    """Create authentication headers for HTTP requests"""
    timestamp = str(int(time.time()))
    node_id = get_node_id()
    
    # Create message to sign
    if isinstance(body, str):
        body = body.encode()
    message = f"{method}{path}{timestamp}{body.decode('utf-8', errors='ignore')}"
    
    signature = sign_data(message)
    
    return {
        "X-Ipex-Signature": signature,
        "X-Ipex-Timestamp": timestamp,
        "X-Ipex-Node-Id": node_id
    }