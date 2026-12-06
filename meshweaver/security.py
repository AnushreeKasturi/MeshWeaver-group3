
from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
    Ed25519PublicKey,
)
from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import serialization
import struct


def generate_key_pair():
    """Generate an Ed25519 private and public key pair."""
    private_key = Ed25519PrivateKey.generate()
    public_key = private_key.public_key()
    return private_key, public_key


def task_data(task, sender_id: str):
    """Create consistent bytes representing the submitted task and sender."""
    task_id = task.task_id.encode("utf-8")
    sender = sender_id.encode("utf-8")
    timeout = struct.pack(">d", task.timeout)

    return (
        len(sender).to_bytes(4, "big")
        + sender
        + len(task_id).to_bytes(4, "big")
        + task_id
        + timeout
        + task.blob
    )


def sign_task(task, private_key, sender_id: str):
    """Sign a task using the sender's private key."""
    return private_key.sign(task_data(task, sender_id))


def verify_task_signature(task, signature, public_key, sender_id: str):
    """Verify a task signature using the sender's public key."""
    try:
        public_key.verify(signature, task_data(task, sender_id))
        return True
    except (InvalidSignature, ValueError, TypeError):
        return False


def save_private_key(private_key):
    """Export private key as raw bytes."""
    return private_key.private_bytes(
        encoding=serialization.Encoding.Raw,
        format=serialization.PrivateFormat.Raw,
        encryption_algorithm=serialization.NoEncryption(),
    )


def save_public_key(public_key):
    """Export public key as raw bytes."""
    return public_key.public_bytes(
        encoding=serialization.Encoding.Raw,
        format=serialization.PublicFormat.Raw,
    )


def load_private_key(key_bytes):
    return Ed25519PrivateKey.from_private_bytes(key_bytes)


def load_public_key(key_bytes):
    return Ed25519PublicKey.from_public_bytes(key_bytes)
