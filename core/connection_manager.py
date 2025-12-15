import asyncio
import datetime
import fcntl
import json
import logging
import os
from pathlib import Path
from typing import Optional, Set

import aiofiles
from fastapi import WebSocket

logger = logging.getLogger(__name__)


class ConnectionManager:
    """
    Uses JSON files for inter-worker communication.
    """

    def __init__(self, data_dir: str = "storage"):
        self.active_connections: Set[WebSocket] = set()
        self._lock = asyncio.Lock()

        # Set up file paths
        self.data_dir = Path(data_dir)
        self.messages_file = self.data_dir / "messages.json"
        self.stats_file = self.data_dir / "worker_stats.json"

        self.worker_id = f"worker-{os.getpid()}"
        self.poll_task: Optional[asyncio.Task] = None
        self.is_shutting_down = False

        # Track processed messages to avoid duplicates
        self.last_message_id = 0

    async def initialize(self):
        logger.info(f"{self.worker_id} initializing file-based manager")

        # Create directory structure
        self.data_dir.mkdir(parents=True, exist_ok=True)
        logger.info(f"Data directory: {self.data_dir}")
        if not self.messages_file.exists():
            await self._write_json(self.messages_file, [])

        if not self.stats_file.exists():
            await self._write_json(self.stats_file, {})

        await self._update_stats()

        self.poll_task = asyncio.create_task(self._poll_messages())

    async def close(self):
        logger.info(f"{self.worker_id} closing")
        if self.poll_task:
            self.poll_task.cancel()
            try:
                await self.poll_task
            except asyncio.CancelledError:
                pass

    async def _read_json(self, filepath: Path) -> any:
        """
        read JSON file with file locking
        """
        try:
            async with aiofiles.open(filepath, "r") as f:
                fcntl.flock(f.fileno(), fcntl.LOCK_SH)
                try:
                    content = await f.read()
                    return json.loads(content) if content else None
                finally:
                    fcntl.flock(f.fileno(), fcntl.LOCK_UN)
        except FileNotFoundError:
            return None
        except json.JSONDecodeError:
            logger.error(f"Invalid JSON in {filepath}")
            return None

    async def _write_json(self, filepath: Path, data: any):
        """
        write JSON file with file locking
        """
        try:
            logger.info(f"Writing to {filepath}")
            async with aiofiles.open(filepath, "w") as f:
                fcntl.flock(f.fileno(), fcntl.LOCK_EX)
                try:
                    await f.write(json.dumps(data, indent=2))
                finally:
                    fcntl.flock(f.fileno(), fcntl.LOCK_UN)
        except Exception as e:
            logger.error(f"Failed to write {filepath}: {e}")

    async def _poll_messages(self):
        """
        messages.json for new broadcast messages
        """
        poll_count = 0
        try:
            while not self.is_shutting_down:
                await asyncio.sleep(1)  # every 1 second
                poll_count += 1

                # Keep worker stats fresh every 10 seconds
                # This prevents stats from becoming stale (>30s) which would
                # cause get_global_connection_count() to return 0
                if poll_count % 10 == 0:
                    await self._update_stats()

                messages = await self._read_json(self.messages_file)
                if not messages:
                    continue

                for msg in messages:
                    msg_id = msg.get("id", 0)
                    if msg_id > self.last_message_id:
                        content = msg.get("content", "")
                        logger.info(f"{self.worker_id} processing message {msg_id}")

                        await self._broadcast_local(content)

                        self.last_message_id = msg_id

                if len(messages) > 100:
                    await self._write_json(self.messages_file, messages[-100:])

        except asyncio.CancelledError:
            logger.info(f"{self.worker_id} stopped polling")

    async def _broadcast_local(self, message: str):
        """send message to all local connections"""
        disconnected = set()

        async with self._lock:
            connections = list(self.active_connections)

        for connection in connections:
            try:
                await connection.send_text(message)
            except Exception as e:
                logger.error(f"{self.worker_id} error sending: {e}")
                disconnected.add(connection)

        if disconnected:
            async with self._lock:
                self.active_connections -= disconnected

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        async with self._lock:
            self.active_connections.add(websocket)

        await self._update_stats()

        logger.info(f"{self.worker_id} client connected")

    async def disconnect(self, websocket: WebSocket):
        async with self._lock:
            self.active_connections.discard(websocket)

        if not self.is_shutting_down:
            try:
                await self._update_stats()
            except asyncio.CancelledError:
                logger.debug(
                    f"{self.worker_id} stats update cancelled during disconnect"
                )
            except Exception as e:
                logger.debug(
                    f"{self.worker_id} stats update failed during disconnect: {e}"
                )

        logger.info(f"{self.worker_id} client disconnected")

    async def broadcast(self, message: str):
        """
        broadcast to all workers by appending to messages.json.
        """
        try:
            messages = await self._read_json(self.messages_file) or []

            next_id = max([m.get("id", 0) for m in messages], default=0) + 1

            # add new message
            messages.append(
                {
                    "id": next_id,
                    "content": message,
                    "worker_id": self.worker_id,
                    "timestamp": datetime.datetime.now(
                        datetime.timezone.utc
                    ).isoformat(),
                }
            )

            await self._write_json(self.messages_file, messages)

            logger.info(f"{self.worker_id} added broadcast message {next_id}")

        except Exception as e:
            logger.error(f"{self.worker_id} failed to broadcast: {e}")

    async def _update_stats(self):
        """update worker's stats in json file"""
        try:
            stats = await self._read_json(self.stats_file) or {}

            stats[self.worker_id] = {
                "connections": len(self.active_connections),
                "last_update": datetime.datetime.now(datetime.timezone.utc).isoformat(),
            }

            await self._write_json(self.stats_file, stats)

        except Exception as e:
            logger.error(f"Failed to update stats: {e}")

    async def get_local_connection_count(self) -> int:
        """get local connection count"""
        async with self._lock:
            return len(self.active_connections)

    async def get_global_connection_count(self) -> int:
        """get total connections across all workers"""
        try:
            stats = await self._read_json(self.stats_file) or {}

            # Filter out stale workers (not updated in last 30 seconds)
            now = datetime.datetime.now(datetime.timezone.utc)
            total = 0

            for worker_id, data in stats.items():
                last_update = datetime.datetime.fromisoformat(data["last_update"])
                age = (now - last_update).total_seconds()

                if age < 30:  # Consider worker active if updated < 30s ago
                    total += data["connections"]

            return total

        except Exception as e:
            logger.error(f"Failed to get global count: {e}")
            return await self.get_local_connection_count()

    async def close_all_connections(self):
        """Close all local connections"""
        async with self._lock:
            connections = list(self.active_connections)

        for connection in connections:
            try:
                await connection.close(code=1001, reason="Server shutting down")
            except:
                pass

        async with self._lock:
            self.active_connections.clear()
