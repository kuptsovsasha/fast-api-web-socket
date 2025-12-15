import asyncio
import logging
import signal

from config import get_config

from .connection_manager import ConnectionManager

logger = logging.getLogger(__name__)


class ShutdownManager:
    def __init__(self, connection_manager: ConnectionManager):
        self.connection_manager = connection_manager
        self.timeout = get_config().WS_SHUTDOWN_TIMEOUT
        self.shutdown_event = asyncio.Event()
        self.shutdown_complete = asyncio.Event()
        self._received_signal = None

    def register_signals(self):
        signal.signal(signal.SIGTERM, self._signal_handler)
        signal.signal(signal.SIGINT, self._signal_handler)

    def _signal_handler(self, signum, frame):
        logger.info(f"Received shutdown signal: {signum}")
        self._received_signal = signum
        self.shutdown_event.set()

    async def wait_for_shutdown(self):
        logger.info("ShutdownManager waiting for shutdown signal...")
        await self.shutdown_event.wait()
        self.connection_manager.is_shutting_down = True
        logger.info("Shutdown signal received. Closing connections...")

        try:
            await asyncio.wait_for(
                self._wait_for_connections_to_close(), timeout=self.timeout
            )
            logger.info("All connections closed gracefully.")
        except asyncio.TimeoutError:
            logger.warning(
                f"Shutdown timeout ({self.timeout}s) reached. Force closing connections..."
            )
            await self.connection_manager.close_all_connections()
        except asyncio.CancelledError:
            logger.info("Shutdown task cancelled.")
        finally:
            self.shutdown_complete.set()
            logger.info("Shutdown manager completed.")
            # Reset signal handlers to default and re-send signal to terminate
            if self._received_signal is not None:
                logger.info(
                    f"Re-sending signal {self._received_signal} to terminate server"
                )
                # Reset to default handler to allow proper termination
                signal.signal(signal.SIGTERM, signal.SIG_DFL)
                signal.signal(signal.SIGINT, signal.SIG_DFL)
                signal.raise_signal(self._received_signal)

    async def _wait_for_connections_to_close(self):
        """Poll until all connections are closed."""
        while True:
            try:
                count = await self.connection_manager.get_local_connection_count()
                logger.info(f"Waiting for connections to close... {count} remaining.")
                if count == 0:
                    break
                await asyncio.sleep(1)
            except asyncio.CancelledError:
                logger.info("Connection wait cancelled.")
                raise
