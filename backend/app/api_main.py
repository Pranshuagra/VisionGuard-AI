
import asyncio
import logging

from datetime import datetime
from fastapi import FastAPI, WebSocket, WebSocketDisconnect

from backend.app.api.routes.events import router as events_router
from backend.app.services.redis_service import consume_events


logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


# Create FastAPI application
app = FastAPI(
    title="VisionGuard AI API",
    description="Real-Time AI Vision Surveillance System",
    version="1.0.0"
)

# Register existing API routes
app.include_router(events_router)


@app.get("/")
def home():
    return {
        "message": "Welcome to VisionGuard AI",
        "project": "Real-Time AI Surveillance System",
        "status": "Running"
    }


@app.get("/health")
def health_check():
    return {
        "status": "healthy",
        "service": "VisionGuard API",
        "timestamp": datetime.now().isoformat()
    }


@app.get("/api/v1/system/info")
def system_info():
    return {
        "project": "VisionGuard AI",
        "version": "1.0.0",
        "modules": {
            "object_detection": "YOLO11n",
            "object_tracking": "ByteTrack",
            "event_detection": "Active",
            "database": "PostgreSQL - Integrated",
            "redis": "Connected",
            "websocket": "Active"
        }
    }


# Redis Streams -> WebSocket
@app.websocket("/ws/events")
async def websocket_events(websocket: WebSocket):

    await websocket.accept()

    logger.info("WebSocket client connected")

    # Listen only to events published after connection
    last_id = "$"

    try:

        while True:

            # Run blocking Redis XREAD outside the event loop
            streams = await asyncio.to_thread(
                consume_events,
                last_id=last_id,
                count=10,
                block=5000
            )

            for stream_name, messages in streams:

                for message_id, event_data in messages:

                    await websocket.send_json({
                        "stream": stream_name,
                        "message_id": message_id,
                        "event": event_data
                    })

                    last_id = message_id

    except WebSocketDisconnect:

        logger.info("WebSocket client disconnected")

    except Exception:

        logger.exception("WebSocket connection error")

    finally:

        logger.info("WebSocket connection closed")
