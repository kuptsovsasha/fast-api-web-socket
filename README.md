# FastAPI WebSocket Service

A FastAPI-based WebSocket server with graceful shutdown handling and Redis pub/sub support for multi-instance deployments.

## Features

- WebSocket endpoint for real-time communication
- Graceful shutdown handling with configurable timeout
- Periodic notifications to connected clients
- Broadcast endpoint for sending messages to all clients
- Environment-based configuration (dev, test, prod)

## Prerequisites

- Python 3.14 or higher
- Docker (optional, for containerized deployment)

## Running Without Docker

### 1. Clone and Setup

```bash
# Clone the repository
git clone <repository-url>
cd fast-api-web-socket

# Create virtual environment
python -m venv venv

# Activate virtual environment
# On macOS/Linux:
source venv/bin/activate
# On Windows:
venv\Scripts\activate
```

### 2. Install Dependencies

```bash
pip install -r requirements.txt
```

### 3. Configure Environment

Copy the example environment file and configure it:

```bash
cp .env.example .env
```

Edit `.env` file with your settings:
```env
ENV_STATE=dev
DEV_WS_SHUTDOWN_TIMEOUT=40
DEV_SECRET_KEY='your-secret-key'
```

### 4. Run the Server

```bash
uvicorn main:app --host 0.0.0.0 --port 8000
```

For development with auto-reload:

```bash
uvicorn main:app --reload
```

For development with several workers:

```bash
uvicorn main:app --workers 2
```

The server will start on `http://0.0.0.0:8000`.


### Environment Variables

| Variable | Description | Default |
|----------|-------------|---------|
| `ENV_STATE` | Environment state (`dev`, `test`, `prod`) | `dev` |
| `DEV_WS_SHUTDOWN_TIMEOUT` | Shutdown timeout in seconds (dev) | `30` |
| `PROD_WS_SHUTDOWN_TIMEOUT` | Shutdown timeout in seconds (prod) | `1800` |
| `DEV_SECRET_KEY` / `PROD_SECRET_KEY` | Application secret key | - |

## API Endpoints

- `GET /ws` - WebSocket endpoint for real-time communication
- `POST /broadcast` - Send a broadcast message to all connected clients

## Shutdown Service

The application includes a `ShutdownManager` that handles graceful termination of WebSocket connections when the server receives a shutdown signal (SIGTERM or SIGINT).

### How It Works

1. **Signal Registration**: On startup, the `ShutdownManager` registers handlers for SIGTERM and SIGINT signals.

2. **Signal Reception**: When a shutdown signal is received (e.g., `docker stop`, `Ctrl+C`, or Kubernetes pod termination):
   - The shutdown event is triggered
   - The `is_shutting_down` flag is set to `True`
   - New WebSocket connections are rejected

3. **Graceful Wait Period**: The manager waits for existing connections to close gracefully:
   - Clients are notified of the impending shutdown
   - Active connections are given time to complete their work
   - The manager polls every second to check if all connections have closed

4. **Timeout Handling**: If connections don't close within the configured timeout (`WS_SHUTDOWN_TIMEOUT`):
   - Force closes all remaining connections
   - Logs a warning about the forced closure

5. **Final Termination**: After all connections are closed:
   - Re-raises the original signal with default handler
   - Allows the process to terminate properly

### Configuration

The shutdown timeout is configurable per environment:

- **Development**: 30 seconds (quick iterations)
- **Test**: 20 seconds
- **Production**: 1800 seconds (30 minutes) - allows long-running connections to complete

This ensures zero-downtime deployments when using rolling updates in Kubernetes or similar orchestration platforms.

## Testing

### Testing WebSocket with Postman

1. Open Postman and create a new **WebSocket Request** (click "New" → "WebSocket")
2. Enter the WebSocket URL: `ws://localhost:8000/ws`
3. Click **"Connect"**
4. You should receive a welcome message like:
   ```json
   {
     "type": "welcome",
     "message": "Connected to worker-abc123",
     "timestamp": "2024-01-15T10:30:00.000000+00:00",
     "worker_id": "worker-abc123"
   }
   ```
5. Type any message in the message field and click **"Send"** to test echo functionality
6. You will receive an echo response:
   ```json
   {
     "type": "echo",
     "message": "Received: your message here",
     "timestamp": "2024-01-15T10:30:05.000000+00:00",
     "worker_id": "worker-abc123"
   }
   ```
7. Every 10 seconds, you will receive a periodic notification:
   ```json
   {
     "type": "periodic",
     "message": "Total: 1, Local: 1",
     "timestamp": "2024-01-15T10:30:10.000000+00:00",
     "worker_id": "worker-abc123"
   }
   ```

### Testing Broadcast Endpoint with curl

Send a broadcast message to all connected WebSocket clients:

```bash
curl -X POST http://localhost:8000/broadcast \
  -H "Content-Type: application/json" \
  -d '{"message": "Hello everyone!"}'
```

Expected response:
```json
{
  "status": "success",
  "worker_id": "worker-abc123",
  "global_connections": 1
}
```

All connected WebSocket clients will receive:
```json
{
  "type": "broadcast",
  "message": "Hello everyone!",
  "timestamp": "2024-01-15T10:35:00.000000+00:00",
  "worker_id": "worker-abc123"
}
```

## Development

### Install Development Dependencies

```bash
pip install -r requirements-dev.txt
```
