"""Start Uvicorn with SIGTERM reported as a clean shutdown."""

import signal

import uvicorn


def main() -> None:
    server = uvicorn.Server(
        uvicorn.Config(
            "app.main:app",
            host="0.0.0.0",
            port=8000,
            access_log=False,
            log_level="warning",
            timeout_graceful_shutdown=8,
        )
    )
    # Uvicorn restores the original handler and replays SIGTERM after the
    # lifespan has drained. Install the graceful handler for that replay.
    signal.signal(signal.SIGTERM, server.handle_exit)
    server.run()


if __name__ == "__main__":
    main()
