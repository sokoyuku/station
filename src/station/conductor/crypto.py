import base64
import json
import os

from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric.mlkem import (
    MLKEM1024PrivateKey,
    MLKEM1024PublicKey,
)
from cryptography.hazmat.primitives.asymmetric.x25519 import X25519PrivateKey, X25519PublicKey
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.kdf.hkdf import HKDF

from station.errors import ExternalError
from station.prototypes.boundary import ext_dict, ext_int, ext_str

PUBLIC_KEY_TOKEN_PREFIX = "lcpk1:"
ENCRYPTED_TOKEN_PREFIX = "lcenc1:"
_HKDF_INFO = b"lcenc1"
_HKDF_SALT = b"\x00" * 32
_KEM_PUBLIC_LEN = 1568
_KEM_CIPHERTEXT_LEN = 1568
_KEM_SEED_LEN = 64
_X_LEN = 32
_NONCE_LEN = 12


def b64url_encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).decode("utf-8").rstrip("=")


def b64url_decode(s: str) -> bytes:
    s = (s or "").strip()
    if not s:
        raise ExternalError("empty base64url")
    pad = "=" * ((4 - (len(s) % 4)) % 4)
    return base64.urlsafe_b64decode(s + pad)


class LocalKey:
    def __init__(self, kem_seed: bytes, x_private: bytes):
        self.kem_seed = kem_seed
        self.x_private = x_private

    def public_token(self) -> str:
        kem = MLKEM1024PrivateKey.from_seed_bytes(self.kem_seed).public_key().public_bytes_raw()
        x_pub = X25519PrivateKey.from_private_bytes(self.x_private).public_key().public_bytes_raw()
        return public_token_from_parts(kem, x_pub)


def default_private_key_path(db_path: str) -> str:
    db_path = (db_path or "").strip()
    if not db_path:
        return "local_conductor_key.pem"
    abs_path = os.path.abspath(db_path)
    dir_path = os.path.dirname(abs_path)
    if not dir_path:
        return "local_conductor_key.pem"
    return os.path.join(dir_path, "local_conductor_key.pem")


def _canonical(obj: dict) -> bytes:
    return json.dumps(obj, separators=(",", ":")).encode("utf-8")


def public_token_from_parts(kem_public: bytes, x_public: bytes) -> str:
    if len(kem_public) != _KEM_PUBLIC_LEN or len(x_public) != _X_LEN:
        raise ExternalError("invalid public key")
    raw = _canonical({"kem": b64url_encode(kem_public), "x": b64url_encode(x_public)})
    return PUBLIC_KEY_TOKEN_PREFIX + b64url_encode(raw)


def parse_public_key_token(token: str) -> tuple[bytes, bytes]:
    token = (token or "").strip()
    if not token.startswith(PUBLIC_KEY_TOKEN_PREFIX):
        raise ExternalError("invalid public key token")
    payload = ext_dict("public key", json.loads(b64url_decode(token[len(PUBLIC_KEY_TOKEN_PREFIX):]).decode("utf-8")))
    kem = b64url_decode(ext_str("public key kem", payload.get("kem"), default="", strip=False))
    x_pub = b64url_decode(ext_str("public key x", payload.get("x"), default="", strip=False))
    if len(kem) != _KEM_PUBLIC_LEN or len(x_pub) != _X_LEN:
        raise ExternalError("invalid public key token")
    return kem, x_pub


def generate_key() -> LocalKey:
    kem = MLKEM1024PrivateKey.generate()
    x_priv = X25519PrivateKey.generate()
    return LocalKey(kem.private_bytes_raw(), x_priv.private_bytes_raw())


def load_private_key(path: str) -> LocalKey:
    with open(path, "rb") as f:
        raw = f.read()
    payload = ext_dict("private key", json.loads(raw.decode("utf-8")))
    if ext_int("private key v", payload.get("v")) != 2:
        raise ExternalError("invalid private key")
    kem_seed = b64url_decode(ext_str("private key kem", payload.get("kem"), default="", strip=False))
    x_private = b64url_decode(ext_str("private key x", payload.get("x"), default="", strip=False))
    if len(kem_seed) != _KEM_SEED_LEN or len(x_private) != _X_LEN:
        raise ExternalError("invalid private key")
    return LocalKey(kem_seed, x_private)


def write_private_key(path: str, key: LocalKey) -> None:
    raw = _canonical({
        "v": 2,
        "kem": b64url_encode(key.kem_seed),
        "x": b64url_encode(key.x_private),
    })
    with open(path, "wb") as f:
        f.write(raw)
    os.chmod(path, 0o600)


def _mix(kem_shared: bytes, x_shared: bytes) -> bytes:
    return HKDF(
        algorithm=hashes.SHA256(),
        length=32,
        salt=_HKDF_SALT,
        info=_HKDF_INFO,
    ).derive(kem_shared + x_shared)


def encrypt_with_public_key_token(public_key_token: str, plaintext: str) -> str:
    kem_public, x_public = parse_public_key_token(public_key_token)
    kem_shared, kem_ct = MLKEM1024PublicKey.from_public_bytes(kem_public).encapsulate()
    eph = X25519PrivateKey.generate()
    x_shared = eph.exchange(X25519PublicKey.from_public_bytes(x_public))
    nonce = os.urandom(_NONCE_LEN)
    ciphertext = AESGCM(_mix(kem_shared, x_shared)).encrypt(nonce, plaintext.encode("utf-8"), None)
    raw = _canonical({
        "v": 2,
        "k": b64url_encode(kem_ct),
        "e": b64url_encode(eph.public_key().public_bytes_raw()),
        "n": b64url_encode(nonce),
        "c": b64url_encode(ciphertext),
    })
    return ENCRYPTED_TOKEN_PREFIX + b64url_encode(raw)


def encrypt_with_public_key(key: LocalKey, plaintext: str) -> str:
    return encrypt_with_public_key_token(key.public_token(), plaintext)


def decrypt_if_encrypted(key: LocalKey | None, token: str) -> tuple[str, bool]:
    token = (token or "").strip()
    if not token.startswith(ENCRYPTED_TOKEN_PREFIX):
        return token, False
    if key is None:
        raise ExternalError("private key not configured")
    payload = ext_dict("encrypted token payload", json.loads(b64url_decode(token[len(ENCRYPTED_TOKEN_PREFIX):]).decode("utf-8")))
    if ext_int("encrypted token v", payload.get("v")) != 2:
        raise ExternalError("invalid encrypted token payload")
    kem_ct = b64url_decode(ext_str("encrypted token k", payload.get("k"), default="", strip=False))
    eph_pub = b64url_decode(ext_str("encrypted token e", payload.get("e"), default="", strip=False))
    nonce = b64url_decode(ext_str("encrypted token n", payload.get("n"), default="", strip=False))
    ciphertext = b64url_decode(ext_str("encrypted token c", payload.get("c"), default="", strip=False))
    if len(kem_ct) != _KEM_CIPHERTEXT_LEN or len(eph_pub) != _X_LEN or len(nonce) != _NONCE_LEN or not ciphertext:
        raise ExternalError("invalid encrypted token payload")
    kem_shared = MLKEM1024PrivateKey.from_seed_bytes(key.kem_seed).decapsulate(kem_ct)
    x_shared = X25519PrivateKey.from_private_bytes(key.x_private).exchange(X25519PublicKey.from_public_bytes(eph_pub))
    plain = AESGCM(_mix(kem_shared, x_shared)).decrypt(nonce, ciphertext, None)
    return plain.decode("utf-8"), True
