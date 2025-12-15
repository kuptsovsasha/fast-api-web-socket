import asyncio
import datetime
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, WebSocket, WebSocketDisconnect

from config import get_config
from core.dto import BroadcastInMessage, BroadcastOutMessage, NotificationMessage
from dependencies import shutdown_manager, websocket_manager

config = get_config()
logging.basicConfig(
    level=getattr(logging, config.LOG_LEVEL),
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info(f"Starting {config.APP_NAME}...")
    await websocket_manager.initialize()
    shutdown_manager.register_signals()

    notification_task = asyncio.create_task(periodic_notification())
    shutdown_task = asyncio.create_task(shutdown_manager.wait_for_shutdown())

    yield

    logger.info("Shutting down application...")
    websocket_manager.is_shutting_down = True

    # Cancel notification task
    notification_task.cancel()
    try:
        await notification_task
    except asyncio.CancelledError:
        pass

    # # Cancel shutdown task if still running
    # if not shutdown_task.done():
    #     shutdown_task.cancel()
    #     try:
    #         await shutdown_task
    #     except asyncio.CancelledError:
    #         pass

    await websocket_manager.close_all_connections()
    await websocket_manager.close()
    logger.info("Application shutdown complete")


app = FastAPI(
    title=config.APP_NAME,
    description="FastAPI WebSocket service",
    lifespan=lifespan,
    debug=config.DEBUG,
)


async def periodic_notification():
    try:
        while not websocket_manager.is_shutting_down:
            await asyncio.sleep(10)
            if websocket_manager.is_shutting_down:
                break

            global_count = await websocket_manager.get_global_connection_count()
            local_count = await websocket_manager.get_local_connection_count()

            if global_count > 0:
                notification = NotificationMessage(
                    type="periodic",
                    message=f"Total: {global_count}, Local: {local_count}",
                    timestamp=datetime.datetime.now(datetime.timezone.utc).isoformat(),
                    worker_id=websocket_manager.worker_id,
                )
                await websocket_manager._broadcast_local(notification.model_dump_json())
    except asyncio.CancelledError:
        pass


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    if websocket_manager.is_shutting_down:
        await websocket.close(code=1001)
        return

    await websocket_manager.connect(websocket)

    try:
        welcome = NotificationMessage(
            type="welcome",
            message=f"Connected to {websocket_manager.worker_id}",
            timestamp=datetime.datetime.now(datetime.timezone.utc).isoformat(),
            worker_id=websocket_manager.worker_id,
        )
        await websocket.send_text(welcome.model_dump_json())

        while not websocket_manager.is_shutting_down:
            data = await websocket.receive_text()

            response = NotificationMessage(
                type="echo",
                message=f"Received: {data}",
                timestamp=datetime.datetime.now(datetime.timezone.utc).isoformat(),
                worker_id=websocket_manager.worker_id,
            )
            await websocket.send_text(response.model_dump_json())

    except WebSocketDisconnect:
        pass
    except asyncio.CancelledError:
        # Handle shutdown - don't pass the error
        logger.debug("WebSocket connection cancelled during shutdown")
    except Exception as e:
        logger.error(f"WebSocket error: {e}")
    finally:
        try:
            await websocket_manager.disconnect(websocket)
        except asyncio.CancelledError:
            # Ignore CancelledError during disconnect in shutdown
            pass
        except Exception as e:
            logger.debug(f"Error during disconnect: {e}")


@app.post("/broadcast")
async def broadcast_message(message: BroadcastInMessage):
    if websocket_manager.is_shutting_down:
        return {"status": "error"}

    notification = NotificationMessage(
        type="broadcast",
        message=message.message,
        timestamp=datetime.datetime.now(datetime.timezone.utc).isoformat(),
        worker_id=websocket_manager.worker_id,
    )

    await websocket_manager.broadcast(notification.model_dump_json())

    return BroadcastOutMessage(
        status="success",
        worker_id=websocket_manager.worker_id,
        global_connections=await websocket_manager.get_global_connection_count(),
    )


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=8000,
        reload=config.DEBUG,
        workers=1,
    )
