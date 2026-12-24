from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from app.domain.order_state import OrderStatus


class LatLng(BaseModel):
    lat: float = Field(ge=-90, le=90)
    lng: float = Field(ge=-180, le=180)


DEFAULT_ITEM_PRICE = 100.0  # used only when a client sends items without prices


def _first(d: dict, *keys):
    for k in keys:
        if d.get(k) is not None:
            return d[k]
    return None


class OrderItem(BaseModel):
    """Accepts common client spellings: qty|quantity, price|unit_price|amount, name|item_id|menu_item_id|id."""
    model_config = ConfigDict(extra="allow")
    name: str = Field(default="item", max_length=200)
    qty: int = Field(default=1, ge=1, le=100)
    price: float = Field(default=DEFAULT_ITEM_PRICE, ge=0)

    @model_validator(mode="before")
    @classmethod
    def _aliases(cls, v):
        if not isinstance(v, dict):
            return v
        v = dict(v)
        name = _first(v, "name", "item_name", "item_id", "menu_item_id", "id", "sku")
        qty = _first(v, "qty", "quantity", "count")
        price = _first(v, "price", "unit_price", "amount", "cost")
        for k in ("item_name", "quantity", "count", "unit_price", "amount", "cost"):
            v.pop(k, None)
        if name is not None:
            v["name"] = str(name)
        if qty is not None:
            v["qty"] = qty
        if price is not None:
            v["price"] = price
        return v


class CreateOrder(BaseModel):
    """Lenient on input shape, strict on values. Documented aliases:
    restaurant_id|restaurantId|restaurant ; items[] ; total|amount ;
    dropoff|delivery_location|delivery_address|drop|location|{lat,lng} at top level.
    No prices and no total -> each item is priced at DEFAULT_ITEM_PRICE."""
    model_config = ConfigDict(extra="ignore", json_schema_extra={"example": {
        "restaurant_id": "<restaurant id>", "items": [{"name": "Margherita", "qty": 2, "price": 249.0}],
        "dropoff": {"lat": 12.9716, "lng": 77.5946}}})
    restaurant_id: str = Field(min_length=1, max_length=64)
    items: list[OrderItem] = Field(default_factory=list, max_length=50)
    total: float | None = Field(default=None, gt=0, description="Optional; computed from items when omitted")
    dropoff: LatLng | None = Field(default=None, description="Defaults to the customer's saved location")
    customer_id: str | None = Field(default=None, description="Admin only")

    @model_validator(mode="before")
    @classmethod
    def _aliases(cls, v):
        if not isinstance(v, dict):
            return v
        v = dict(v)
        rid = _first(v, "restaurant_id", "restaurantId", "restaurant")
        if isinstance(rid, dict):
            rid = rid.get("id")
        if rid is not None:
            v["restaurant_id"] = str(rid)
        if v.get("total") is None and v.get("amount") is not None:
            v["total"] = v["amount"]
        drop = _first(v, "dropoff", "delivery_location", "delivery_address", "dropoff_location", "drop", "location", "address")
        if drop is None and v.get("lat") is not None and v.get("lng") is not None:
            drop = {"lat": v["lat"], "lng": v["lng"]}
        if isinstance(drop, dict):
            lat, lng = _first(drop, "lat", "latitude"), _first(drop, "lng", "lon", "long", "longitude")
            v["dropoff"] = {"lat": lat, "lng": lng} if lat is not None and lng is not None else None
        else:
            v["dropoff"] = None
        if isinstance(v.get("items"), list) and v["items"] and not isinstance(v["items"][0], dict):
            v["items"] = [{"name": str(x)} for x in v["items"]]
        return v

    @model_validator(mode="after")
    def _ensure_amount(self):
        if self.total is None and not self.items:
            self.items = [OrderItem()]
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
