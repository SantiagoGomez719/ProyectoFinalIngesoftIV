import base64
import binascii
import hashlib
import hmac
import json
import os
import time
from app.settings import ACCESS_TOKEN_TTL_SECONDS, JWT_SECRET


PASSWORD_ITERATIONS = 310_000
TOKEN_ISSUER = "ami-admin-security"


def _secret() -> bytes:
    value = JWT_SECRET.encode("utf-8")
    if len(value) < 32:
        raise RuntimeError("JWT_SECRET debe tener al menos 32 bytes")
    return value


def _encode(value: bytes) -> str:
    return base64.urlsafe_b64encode(value).rstrip(b"=").decode("ascii")


def _decode(value: str) -> bytes:
    return base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))


def hash_password(password: str) -> str:
    if len(password) < 12:
        raise ValueError("La contraseña debe tener al menos 12 caracteres")
    salt = os.urandom(16)
    derived = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, PASSWORD_ITERATIONS)
    return f"pbkdf2_sha256${PASSWORD_ITERATIONS}${salt.hex()}${derived.hex()}"


def verify_password(password: str, encoded: str) -> bool:
    try:
        algorithm, iterations, salt_hex, hash_hex = encoded.split("$", maxsplit=3)
        if algorithm != "pbkdf2_sha256":
            return False
        derived = hashlib.pbkdf2_hmac(
            "sha256", password.encode("utf-8"), bytes.fromhex(salt_hex), int(iterations)
        )
        return hmac.compare_digest(derived.hex(), hash_hex)
    except (TypeError, ValueError):
        return False


def issue_access_token(username: str) -> tuple[str, int]:
    now = int(time.time())
    header = {"alg": "HS256", "typ": "JWT"}
    payload = {
        "sub": username,
        "iss": TOKEN_ISSUER,
        "iat": now,
        "exp": now + ACCESS_TOKEN_TTL_SECONDS,
    }
    message = f"{_encode(json.dumps(header, separators=(',', ':')).encode())}." \
        f"{_encode(json.dumps(payload, separators=(',', ':')).encode())}"
    signature = hmac.new(_secret(), message.encode("ascii"), hashlib.sha256).digest()
    return f"{message}.{_encode(signature)}", ACCESS_TOKEN_TTL_SECONDS


def validate_access_token(token: str) -> str:
    try:
        header_part, payload_part, signature_part = token.split(".")
        message = f"{header_part}.{payload_part}"
        expected = hmac.new(_secret(), message.encode("ascii"), hashlib.sha256).digest()
        if not hmac.compare_digest(expected, _decode(signature_part)):
            raise ValueError("Firma inválida")
        header = json.loads(_decode(header_part))
        payload = json.loads(_decode(payload_part))
        now = int(time.time())
        if header != {"alg": "HS256", "typ": "JWT"}:
            raise ValueError("Algoritmo de token no permitido")
        if payload.get("iss") != TOKEN_ISSUER or int(payload.get("exp", 0)) <= now:
            raise ValueError("Token vencido o emisor inválido")
        username = payload.get("sub")
        if not isinstance(username, str) or not username:
            raise ValueError("Token sin usuario")
        return username
    except (ValueError, TypeError, KeyError, binascii.Error, UnicodeDecodeError) as exc:
        raise ValueError("Token inválido") from exc
