"""HTTP health endpoints beside the Kafka consumer."""

from contextlib import asynccontextmanager
from threading import Event, Thread

from confluent_kafka import Producer
from fastapi import FastAPI, HTTPException, Request

from .consumer import consume
from .handler import decode, process
from .runtime import Config, Observability, is_ready


def create_app() -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        config = Config.load("notification", consumer=True)
        stats = Observability(
            config, ("events_received", "events_processed", "events_rejected", "processing_errors")
        )
        stop = Event()
        worker = Thread(target=consume, args=(config, stats, stop, decode, process), daemon=True)
        app.state.stats = stats
        app.state.config = config
        app.state.worker = worker
        app.state.kafka = Producer(
            {
                "bootstrap.servers": config.brokers,
                "client.id": f"{config.client_id}-readiness",
                "socket.timeout.ms": 2000,
            }
        )
        worker.start()
        try:
            yield
        finally:
            stop.set()
            worker.join(timeout=8)
            if worker.is_alive():
                stats.log("processing_error", level="ERROR", error="consumer shutdown timed out")

    app = FastAPI(lifespan=lifespan)

    @app.get("/health")
    def health(request: Request) -> dict:
        if not request.app.state.worker.is_alive():
            raise HTTPException(503, "consumer worker stopped")
        return request.app.state.stats.health()

    @app.get("/ready")
    def ready(request: Request) -> dict:
        state = request.app.state
        if not state.worker.is_alive() or not is_ready(state.config, state.kafka):
            raise HTTPException(503, "consumer, database or broker unavailable")
        return state.stats.health()

    return app


app = create_app()
