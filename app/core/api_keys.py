"""API keys: issued once in plain text, stored only as a SHA-256 digest.

The keys are 256-bit random tokens, so a fast hash is enough; slow,
salted password hashing protects low-entropy secrets, which these are not.
"""

import hashlib
import secrets

KEY_PREFIX = "ajqb_"


def generate_api_key() -> str:
    return KEY_PREFIX + secrets.token_urlsafe(32)


def hash_api_key(key: str) -> str:
    return hashlib.sha256(key.encode()).hexdigest()
