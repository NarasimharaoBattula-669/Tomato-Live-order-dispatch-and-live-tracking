import time
from dataclasses import dataclass
from enum import StrEnum

import jwt
from fastapi import Depends, Request

from app.config import get_settings
from app.core.errors import Forbidden, Unauthorized


class Role(StrEnum):
    CUSTOMER = "customer"
    RESTAURANT = "restaurant"
    RIDER = "rider"
    ADMIN = "admin"


@dataclass(frozen=True)
class Principal:
    id: str
    role: Role

    def is_(self, *roles: Role) -> bool:
        return self.role in roles


def issue_token(subject: str, role: Role) -> str:
    s = get_settings()
    now = int(time.time())
    return jwt.encode({"sub": subject, "role": role.value, "iat": now, "exp": now + s.jwt_ttl_seconds}, s.jwt_secret, "HS256")


def decode_token(token: str) -> Principal:
    try:
        claims = jwt.decode(token, get_settings().jwt_secret, algorithms=["HS256"])
        return Principal(id=claims["sub"], role=Role(claims["role"]))
    except (jwt.PyJWTError, KeyError, ValueError) as e:
        raise Unauthorized("Invalid or expired token") from e


async def current_principal(request: Request) -> Principal:
    auth = request.headers.get("authorization", "")
    scheme, _, token = auth.partition(" ")
    if scheme.lower() != "bearer" or not token:
        # EventSource can't set headers, so SSE also accepts ?token=
        token = request.query_params.get("token", "")
        if not token:
            raise Unauthorized("Missing bearer token")
    return decode_token(token)


def require_roles(*roles: Role):
    async def dep(p: Principal = Depends(current_principal)) -> Principal:
        if p.role not in roles and p.role != Role.ADMIN:
            raise Forbidden(f"Requires role: {', '.join(r.value for r in roles)}")
        return p

    return dep


def ensure_self_or_admin(p: Principal, resource_owner_id: str) -> None:
    if p.role != Role.ADMIN and p.id != resource_owner_id:
        raise Forbidden("Not allowed to act on this resource")
