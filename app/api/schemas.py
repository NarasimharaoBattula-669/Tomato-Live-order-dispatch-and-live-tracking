from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from app.domain.order_state import OrderStatus


class LatLng(BaseModel):
    lat: float = Field(ge=-90, le=90)
    lng: float = Field(ge=-180, le=180)


class OrderItem(BaseModel):
    model_config = ConfigDict(extra="allow")
    name: str = Field(default="item", max_length=200)
    qty: int = Field(default=1, ge=1, le=100)
    price: float = Field(ge=0)


class CreateOrder(BaseModel):
    model_config = ConfigDict(extra="ignore", json_schema_extra={"example": {
        "restaurant_id": "<restaurant id>", "items": [{"name": "Margherita", "qty": 2, "price": 249.0}],
        "dropoff": {"lat": 12.9716, "lng": 77.5946}}})
    restaurant_id: str = Field(min_length=1, max_length=64)
    items: list[OrderItem] = Field(default_factory=list, max_length=50)
    total: float | None = Field(default=None, gt=0, description="Optional; computed from items when omitted")
    dropoff: LatLng | None = Field(default=None, description="Defaults to the customer's saved location")
    customer_id: str | None = Field(default=None, description="Admin only")

    @model_validator(mode="after")
    def _need_amount(self):
        if self.total is None and not self.items:
            raise ValueError("Provide items or total")
        return self


class StatusUpdate(BaseModel):
    status: OrderStatus
    reason: str | None = Field(default=None, max_length=500)


class LocationPing(BaseModel):
    lat: float = Field(ge=-90, le=90)
    lng: float = Field(ge=-180, le=180)
    ts: float | None = Field(default=None, description="Unix seconds; defaults to server time")


class DeclineOffer(BaseModel):
    reason: str | None = Field(default=None, max_length=200)


class SupportQuestion(BaseModel):
    question: str = Field(min_length=1, max_length=1000)
    order_id: str | None = None


class EvalActorsRequest(BaseModel):
    riders: int = Field(default=0, ge=0, le=2000)
    restaurants: int = Field(default=0, ge=0, le=2000)
    customers: int = Field(default=0, ge=0, le=5000)
    admins: int = Field(default=0, ge=0, le=10)
    near: LatLng = LatLng(lat=12.9716, lng=77.5946)
    rider_capacity: int = Field(default=2, ge=1, le=10)
    spread_km: float = Field(default=2.0, ge=0, le=50)


class ErrorOut(BaseModel):
    class Err(BaseModel):
        code: str
        message: str
        details: object | None = None
    error: Err


class OrderOut(BaseModel):
    model_config = ConfigDict(extra="allow")
    id: str
    status: OrderStatus
    total: float
    payment_status: Literal["PENDING", "PAID"]
    rider_id: str | None
