import hmac
from uuid import uuid4

import psycopg
from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel, Field, field_validator

from app.security import hash_password, issue_access_token, validate_access_token, verify_password
from app.settings import INTERNAL_SERVICE_TOKEN, RELATIONAL_DATABASE_URL


app = FastAPI(title="AMI Administration and Security Service", version="0.1.0")
ALLOWED_ROLES = {"admin", "operator", "external"}


class LoginRequest(BaseModel):
    username: str = Field(min_length=1, max_length=120)
    password: str = Field(min_length=1, max_length=256)


class UserCreateRequest(BaseModel):
    username: str = Field(min_length=3, max_length=120, pattern=r"^[a-zA-Z0-9_.@-]+$")
    password: str = Field(min_length=12, max_length=256)
    role: str
    zones: list[str] = Field(default_factory=list, max_length=100)

    @field_validator("zones")
    @classmethod
    def normalized_zones(cls, values: list[str]) -> list[str]:
        normalized = [zone.strip() for zone in values]
        if any(not zone for zone in normalized):
            raise ValueError("Las zonas no pueden estar vacías")
        if len(set(normalized)) != len(normalized):
            raise ValueError("No repitas zonas")
        return normalized


def require_internal_key(value: str | None) -> None:
    expected = INTERNAL_SERVICE_TOKEN
    if len(expected) < 32 or value is None or not hmac.compare_digest(value, expected):
        raise HTTPException(status_code=403, detail="Servicio interno no autorizado")


def current_user_context(username: str) -> dict | None:
    with psycopg.connect(RELATIONAL_DATABASE_URL) as connection:
        user = connection.execute(
            "SELECT username, role, enabled FROM ami_users WHERE username = %s",
            (username,),
        ).fetchone()
        if user is None or not user[2]:
            return None
        zones = connection.execute(
            "SELECT zone FROM ami_user_zone_assignments WHERE username = %s ORDER BY zone",
            (username,),
        ).fetchall()
    return {"username": user[0], "role": user[1], "zones": [row[0] for row in zones]}


@app.get("/health")
def health() -> dict:
    return {"status": "ok", "service": "admin-security"}


@app.post("/auth/token")
def create_token(payload: LoginRequest) -> dict:
    try:
        with psycopg.connect(RELATIONAL_DATABASE_URL) as connection:
            user = connection.execute(
                "SELECT password_hash, enabled FROM ami_users WHERE username = %s",
                (payload.username,),
            ).fetchone()
        if user is None or not user[1] or not verify_password(payload.password, user[0]):
            raise HTTPException(status_code=401, detail="Credenciales inválidas")
        context = current_user_context(payload.username)
        if context is None:
            raise HTTPException(status_code=401, detail="Credenciales inválidas")
        token, expires_in = issue_access_token(payload.username)
    except psycopg.Error as exc:
        raise HTTPException(status_code=503, detail="No fue posible autenticar el usuario") from exc
    except RuntimeError as exc:
        raise HTTPException(status_code=503, detail="La seguridad no está configurada") from exc
    return {
        "access_token": token,
        "token_type": "bearer",
        "expires_in": expires_in,
        "username": context["username"],
        "role": context["role"],
        "zones": context["zones"],
    }


@app.post("/internal/verify")
def verify_token(authorization: str | None = Header(default=None),
                 x_internal_service_token: str | None = Header(default=None)) -> dict:
    require_internal_key(x_internal_service_token)
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Token de acceso requerido")
    try:
        username = validate_access_token(authorization[7:])
        context = current_user_context(username)
    except ValueError as exc:
        raise HTTPException(status_code=401, detail="Token inválido o vencido") from exc
    except RuntimeError as exc:
        raise HTTPException(status_code=503, detail="La seguridad no está configurada") from exc
    except psycopg.Error as exc:
        raise HTTPException(status_code=503, detail="No fue posible validar el usuario") from exc
    if context is None:
        raise HTTPException(status_code=401, detail="Usuario deshabilitado o inexistente")
    return context


@app.post("/internal/users", status_code=201)
def create_user(payload: UserCreateRequest,
                x_internal_service_token: str | None = Header(default=None)) -> dict:
    require_internal_key(x_internal_service_token)
    role = payload.role.strip().lower()
    if role not in ALLOWED_ROLES:
        raise HTTPException(status_code=422, detail=f"El rol debe ser uno de {sorted(ALLOWED_ROLES)}")
    if len(set(payload.zones)) != len(payload.zones):
        raise HTTPException(status_code=422, detail="No repitas zonas")
    if role == "admin" and payload.zones:
        raise HTTPException(status_code=422, detail="Los administradores no requieren asignación de zonas")
    try:
        password_hash = hash_password(payload.password)
        with psycopg.connect(RELATIONAL_DATABASE_URL) as connection:
            connection.execute(
                """INSERT INTO ami_users (user_id, username, password_hash, role)
                   VALUES (%s, %s, %s, %s)""",
                (uuid4(), payload.username, password_hash, role),
            )
            connection.executemany(
                "INSERT INTO ami_user_zone_assignments (username, zone) VALUES (%s, %s)",
                [(payload.username, zone) for zone in payload.zones],
            )
    except psycopg.errors.UniqueViolation as exc:
        raise HTTPException(status_code=409, detail="El usuario ya existe") from exc
    except psycopg.Error as exc:
        raise HTTPException(status_code=503, detail="No fue posible crear el usuario") from exc
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    return {"username": payload.username, "role": role, "zones": payload.zones, "enabled": True}
