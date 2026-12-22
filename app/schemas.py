"""Request models. Field aliases keep the API tolerant of common naming variants (qty/quantity, lon/lng...)."""
from typing import Literal

from pydantic import AliasChoices, BaseModel, ConfigDict, Field, model_validator


class Point(BaseModel):
    model_config = ConfigDict(extra="ignore")
    lat: float = Field(ge=-90, le=90, validation_alias=AliasChoices("lat", "latitude"))
    lng: float = Field(ge=-180, le=180, validation_alias=AliasChoices("lng", "lon", "long", "longitude"))


class RegisterIn(BaseModel):
    email: str = Field(min_length=5, max_length=200, pattern=r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
    password: str = Field(min_length=8, max_length=200)
    name: str = Field(min_length=1, max_length=120)
    role: Literal["customer", "restaurant", "rider"]
    lat: float | None = Field(default=None, ge=-90, le=90)
    lng: float | None = Field(default=None, ge=-180, le=180)
    capacity: int = Field(default=2, ge=1, le=10, description="riders only")


class LoginIn(BaseModel):
    email: str
    password: str


class ItemIn(BaseModel):
    model_config = ConfigDict(extra="ignore")
    name: str | None = Field(default=None, max_length=200)
    item_id: str | None = None
    quantity: int = Field(default=1, ge=1, le=100, validation_alias=AliasChoices("quantity", "qty"))
    price: float | None = Field(default=None, ge=0, validation_alias=AliasChoices("price", "unit_price"))


class OrderIn(BaseModel):
    model_config = ConfigDict(extra="ignore")
    restaurant_id: str
    items: list[ItemIn] = Field(default_factory=list, max_length=100)
    total: float | None = Field(default=None, ge=0, validation_alias=AliasChoices("total", "amount"))
    notes: str | None = Field(default=None, max_length=500)
    delivery: Point | None = Field(default=None, validation_alias=AliasChoices(
        "delivery", "delivery_location", "customer_location", "drop_location", "dropoff", "destination", "location"))
    lat: float | None = Field(default=None, ge=-90, le=90, validation_alias=AliasChoices("lat", "delivery_lat"))
    lng: float | None = Field(default=None, ge=-180, le=180, validation_alias=AliasChoices("lng", "lon", "delivery_lng"))

    @model_validator(mode="after")
    def _need_content(self):
        if not self.items and not self.total:
            raise ValueError("provide at least one item or a positive total")
        return self

    def delivery_point(self):
        if self.delivery:
            return (self.delivery.lat, self.delivery.lng)
        if self.lat is not None and self.lng is not None:
            return (self.lat, self.lng)
        return None


class StatusIn(BaseModel):
    status: str
    reason: str | None = Field(default=None, max_length=300)

    @model_validator(mode="after")
    def _norm(self):
        self.status = self.status.strip().upper()
        if self.status not in ("PLACED", "ACCEPTED", "READY", "PICKED_UP", "DELIVERED", "CANCELLED"):
            raise ValueError("status must be one of PLACED, ACCEPTED, READY, PICKED_UP, DELIVERED, CANCELLED")
        return self


class LocationIn(BaseModel):
    model_config = ConfigDict(extra="ignore")
    lat: float = Field(ge=-90, le=90, validation_alias=AliasChoices("lat", "latitude"))
    lng: float = Field(ge=-180, le=180, validation_alias=AliasChoices("lng", "lon", "longitude"))


class SupportIn(BaseModel):
    question: str = Field(min_length=2, max_length=1000)
    order_id: str | None = None


class NearIn(BaseModel):
    lat: float = Field(ge=-90, le=90)
    lng: float = Field(ge=-180, le=180)


class EvalActorsIn(BaseModel):
    riders: int = Field(default=0, ge=0, le=2000)
    restaurants: int = Field(default=0, ge=0, le=500)
    customers: int = Field(default=0, ge=0, le=2000)
    near: NearIn
    rider_capacity: int = Field(default=2, ge=1, le=10)
