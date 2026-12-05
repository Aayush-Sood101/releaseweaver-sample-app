"""Public Order API."""

import os
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Annotated
from uuid import UUID, uuid4

from fastapi import FastAPI, HTTPException, Request
from pydantic import BaseModel, ConfigDict, EmailStr, Field
from sqlalchemy import Engine, create_engine, select
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from .events import Publisher, PublishError
from .models import Order
from .runtime import Config, Observability


class CreateOrder(BaseModel):
    customer_email: EmailStr
    total_cents: Annotated[int, Field(strict=True, gt=0, le=2**63 - 1)]


class OrderView(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    customer_email: str
    total_cents: int
    status: str
    created_at: datetime


class HealthView(BaseModel):
    status: str
    service: str
    version: str
    counters: dict[str, int]


class ErrorView(BaseModel):
    detail: str


def create_app(*, engine: Engine | None = None, publisher: Publisher | None = None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        config = Config.load("order")
        try:
            max_total = int(os.getenv("MAX_ORDER_TOTAL_CENTS", "10000000"))
            if not 0 < max_total < 2**63:
                raise ValueError
        except ValueError as error:
            raise ValueError("MAX_ORDER_TOTAL_CENTS must be a positive bigint") from error
        db_engine = engine or create_engine(
            make_url(config.database_url).set(drivername="postgresql+psycopg"),
            pool_pre_ping=True,
            connect_args={"connect_timeout": 2},
        )
        broker = publisher or Publisher.connect(config)
        app.state.sessions = sessionmaker(db_engine, expire_on_commit=False)
        app.state.broker = broker
        app.state.max_total = max_total
        app.state.stats = Observability(
            config, ("orders_created", "events_published", "publish_failures")
        )
        try:
            yield
        finally:
            broker.close()
            db_engine.dispose()

    app = FastAPI(title="Order Service", version="1", lifespan=lifespan)

    @app.get("/health")
    def health(request: Request) -> HealthView:
        return HealthView(**request.app.state.stats.health())

    @app.get("/ready", responses={503: {"model": ErrorView}})
    def ready(request: Request) -> HealthView:
        if not request.app.state.broker.ready():
            raise HTTPException(503, "database or broker unavailable")
        return HealthView(**request.app.state.stats.health())

    @app.post(
        "/orders",
        status_code=201,
        responses={422: {"description": "Invalid order"}, 503: {"model": ErrorView}},
    )
    def create_order(data: CreateOrder, request: Request) -> OrderView:
        if data.total_cents > request.app.state.max_total:
            raise HTTPException(422, "total_cents exceeds the configured maximum")
        order = Order(
            id=uuid4(),
            customer_email=data.customer_email,
            total_cents=data.total_cents,
            status="created",
            created_at=datetime.now(UTC),
        )
        stats = request.app.state.stats
        try:
            with request.app.state.sessions.begin() as session:
                session.add(order)
                session.flush()
                request.app.state.broker.publish(order)
                stats.count("events_published")
                stats.log("event_published", order_id=order.id)
        except PublishError as error:
            stats.count("publish_failures")
            stats.log("publish_failed", level="ERROR", order_id=order.id, error=str(error))
            raise HTTPException(503, "broker unavailable") from error
        stats.count("orders_created")
        stats.log("order_created", order_id=order.id)
        return OrderView.model_validate(order)

    @app.get("/orders/{id}", responses={404: {"model": ErrorView}})
    def get_order(id: UUID, request: Request) -> OrderView:
        with request.app.state.sessions() as session:
            order = session.get(Order, id)
            if order is None:
                raise HTTPException(404, "order not found")
            return OrderView.model_validate(order)

    @app.post(
        "/orders/{id}/cancel", responses={404: {"model": ErrorView}, 409: {"model": ErrorView}}
    )
    def cancel_order(id: UUID, request: Request) -> OrderView:
        with request.app.state.sessions.begin() as session:
            order = session.scalar(select(Order).where(Order.id == id).with_for_update())
            if order is None:
                raise HTTPException(404, "order not found")
            if order.status == "cancelled":
                raise HTTPException(409, "order already cancelled")
            order.status = "cancelled"
        request.app.state.stats.log("order_cancelled", order_id=id)
        return OrderView.model_validate(order)

    return app


app = create_app()
