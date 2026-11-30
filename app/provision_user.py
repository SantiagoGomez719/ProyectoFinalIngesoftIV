import argparse
from getpass import getpass
from uuid import uuid4

import psycopg

from app.security import hash_password
from app.settings import RELATIONAL_DATABASE_URL


def main() -> None:
    parser = argparse.ArgumentParser(description="Crea un usuario AMI sin exponer la contraseña en argumentos")
    parser.add_argument("--username", required=True)
    parser.add_argument("--role", required=True, choices=("admin", "operator", "external"))
    parser.add_argument("--zones", default="", help="Zonas separadas por coma para operadores/externos")
    args = parser.parse_args()

    if args.role == "admin" and args.zones.strip():
        parser.error("Un admin no requiere zonas")
    password = getpass("Contraseña (mínimo 12 caracteres): ")
    confirmation = getpass("Confirma la contraseña: ")
    if password != confirmation:
        parser.error("Las contraseñas no coinciden")
    try:
        encoded = hash_password(password)
    except ValueError as exc:
        parser.error(str(exc))

    zones = sorted({zone.strip() for zone in args.zones.split(",") if zone.strip()})
    with psycopg.connect(RELATIONAL_DATABASE_URL) as connection:
        connection.execute(
            "INSERT INTO ami_users (user_id, username, password_hash, role) VALUES (%s, %s, %s, %s)",
            (uuid4(), args.username, encoded, args.role),
        )
        connection.executemany(
            "INSERT INTO ami_user_zone_assignments (username, zone) VALUES (%s, %s)",
            [(args.username, zone) for zone in zones],
        )
    print(f"Usuario {args.username} creado con rol {args.role} y {len(zones)} zonas asignadas.")


if __name__ == "__main__":
    main()
