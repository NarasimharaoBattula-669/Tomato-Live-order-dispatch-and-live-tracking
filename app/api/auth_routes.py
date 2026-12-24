"""Auth outside the eval hook.

There are no passwords by design (the brief tests with issued JWTs). Production-style bootstrap:
  * POST /api/auth/admin-token  with X-Admin-Key: <ADMIN_API_KEY>  -> admin JWT
  * POST /api/admin/users       (admin) creates any actor and returns its JWT
  * GET  /api/auth/me           who am I
  * POST /api/auth/refresh      fresh JWT for the current principal
"""
import hmac

from fastapi import APIRouter, Depends, Header, Request
from pydantic import BaseModel, Field

from app.api.schemas import LatLng
from app.core.errors import NotFound, Unauthorized
from app.core.security import Principal, Role, current_principal, issue_token, require_roles
from app.db.models import Rider, User

router = APIRouter(prefix="/api", tags=["auth"])


class CreateUser(BaseModel):
    role: Role
    name: str = Field(min_length=1, max_length=120)
    location: LatLng | None = None
    capacity: int = Field(default=2, ge=1, le=10, description="Riders only")


@router.post("/auth/admin-token", summary="Exchange the deployment's ADMIN_API_KEY for an admin JWT")
async def admin_token(request: Request, x_admin_key: str | None = Header(default=None, alias="X-Admin-Key")):
    ct = request.app.state.container
    key = ct.settings.admin_api_key
    if not key:
        raise NotFound("Not found")  # feature off unless the deployment sets ADMIN_API_KEY
    if not x_admin_key or not hmac.compare_digest(x_admin_key, key):
        raise Unauthorized("Invalid admin key", code="INVALID_ADMIN_KEY")
    async with ct.db.session() as s:
        admin = User(role=Role.ADMIN, name="admin")
        s.add(admin)
        await s.commit()
    return {"id": admin.id, "role": "admin", "token": issue_token(admin.id, Role.ADMIN)}


@router.post("/admin/users", status_code=201, summary="Create a customer, restaurant, rider or admin (admin only)")
async def create_user(body: CreateUser, request: Request, _: Principal = Depends(require_roles(Role.ADMIN))):
    ct = request.app.state.container
    async with ct.db.session() as s:
        u = User(role=body.role, name=body.name,
                 lat=body.location.lat if body.location else None, lng=body.location.lng if body.location else None)
        s.add(u)
        await s.flush()
        if body.role == Role.RIDER:
            s.add(Rider(id=u.id, capacity=body.capacity, load=0))
        await s.commit()
    out = {"id": u.id, "role": body.role, "name": u.name, "token": issue_token(u.id, body.role)}
    if body.role == Role.RIDER:
        out["capacity"] = body.capacity
    return out


@router.get("/auth/me")
async def me(request: Request, p: Principal = Depends(current_principal)):
    async with request.app.state.container.db.session() as s:
        u = await s.get(User, p.id)
    if not u:
        raise Unauthorized("User no longer exists")
    return {"id": u.id, "role": u.role, "name": u.name}


@router.post("/auth/refresh")
async def refresh(p: Principal = Depends(current_principal)):
    return {"token": issue_token(p.id, p.role)}
