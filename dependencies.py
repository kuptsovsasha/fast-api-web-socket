from config import get_config
from core.connection_manager import ConnectionManager
from core.shutdown_manager import ShutdownManager

config = get_config()

websocket_manager = ConnectionManager(data_dir=config.STORAGE_DIR)
shutdown_manager = ShutdownManager(websocket_manager)
