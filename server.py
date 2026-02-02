#!/usr/bin/env python3
"""
PC Club Game Manager - WebSocket Server
Runs on Ubuntu server, handles communication between clients and admin
"""
import asyncio
import json
import logging
from datetime import datetime
from typing import Dict, Set
import websockets
from websockets.server import WebSocketServerProtocol

import database

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s | %(levelname)s | %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger(__name__)

# Server configuration
HOST = "0.0.0.0"
PORT = 8765

# Connected clients and admins
clients: Dict[str, WebSocketServerProtocol] = {}  # client_id -> websocket
admins: Set[WebSocketServerProtocol] = set()

# Client info cache
client_info: Dict[str, dict] = {}  # client_id -> {name, games, last_update}


async def broadcast_to_admins(message: dict):
    """Send a message to all connected admins."""
    if admins:
        msg = json.dumps(message, ensure_ascii=False)
        await asyncio.gather(
            *[admin.send(msg) for admin in admins],
            return_exceptions=True
        )


async def send_clients_list():
    """Send updated clients list to all admins."""
    clients_data = []
    for client_id, info in client_info.items():
        clients_data.append({
            "id": client_id,
            "name": info.get("name", "Unknown"),
            "online": client_id in clients,
            "games_count": len(info.get("games", [])),
            "last_update": info.get("last_update", "")
        })
    
    await broadcast_to_admins({
        "type": "clients_list",
        "clients": clients_data
    })


async def handle_client(websocket: WebSocketServerProtocol, client_id: str, name: str):
    """Handle messages from a client PC."""
    ip_address = websocket.remote_address[0] if websocket.remote_address else "unknown"
    
    # Register client
    clients[client_id] = websocket
    client_info[client_id] = {
        "name": name,
        "games": [],
        "last_update": datetime.now().isoformat()
    }
    
    await database.register_client(client_id, name, ip_address)
    logger.info(f"🖥️  Client connected: {name} ({client_id}) from {ip_address}")
    
    # Notify admins
    await send_clients_list()
    await broadcast_to_admins({
        "type": "client_connected",
        "client_id": client_id,
        "name": name
    })
    
    try:
        async for message in websocket:
            try:
                data = json.loads(message)
                msg_type = data.get("type")
                
                if msg_type == "games_update":
                    games = data.get("games", [])
                    client_info[client_id]["games"] = games
                    client_info[client_id]["last_update"] = datetime.now().isoformat()
                    
                    await database.update_client_games(client_id, games)
                    logger.info(f"📦 Games update from {name}: {len(games)} games")
                    
                    # Notify admins about the update
                    await broadcast_to_admins({
                        "type": "games_update",
                        "client_id": client_id,
                        "games": games
                    })
                    await send_clients_list()
                    
                elif msg_type == "ping":
                    await websocket.send(json.dumps({"type": "pong"}))
                    
            except json.JSONDecodeError:
                logger.warning(f"Invalid JSON from client {client_id}")
                
    except websockets.ConnectionClosed:
        pass
    finally:
        # Clean up on disconnect
        if client_id in clients:
            del clients[client_id]
        await database.set_client_offline(client_id)
        logger.info(f"🔌 Client disconnected: {name} ({client_id})")
        
        await send_clients_list()
        await broadcast_to_admins({
            "type": "client_disconnected",
            "client_id": client_id,
            "name": name
        })


async def handle_admin(websocket: WebSocketServerProtocol):
    """Handle messages from admin panel."""
    admins.add(websocket)
    ip_address = websocket.remote_address[0] if websocket.remote_address else "unknown"
    logger.info(f"👑 Admin connected from {ip_address}")
    
    # Send current clients list
    await send_clients_list()
    
    # Send all games for each client
    for client_id, info in client_info.items():
        await websocket.send(json.dumps({
            "type": "games_update",
            "client_id": client_id,
            "games": info.get("games", [])
        }, ensure_ascii=False))
    
    try:
        async for message in websocket:
            try:
                data = json.loads(message)
                msg_type = data.get("type")
                
                if msg_type == "request_games":
                    # Request specific client's games
                    target_id = data.get("client_id")
                    if target_id in client_info:
                        await websocket.send(json.dumps({
                            "type": "games_update",
                            "client_id": target_id,
                            "games": client_info[target_id].get("games", [])
                        }, ensure_ascii=False))
                        
                elif msg_type == "request_refresh":
                    # Request client to rescan games
                    target_id = data.get("client_id")
                    if target_id in clients:
                        await clients[target_id].send(json.dumps({
                            "type": "request_scan"
                        }))
                        logger.info(f"🔄 Requested games refresh from {target_id}")
                        
                elif msg_type == "ping":
                    await websocket.send(json.dumps({"type": "pong"}))
                    
            except json.JSONDecodeError:
                logger.warning("Invalid JSON from admin")
                
    except websockets.ConnectionClosed:
        pass
    finally:
        admins.discard(websocket)
        logger.info(f"👑 Admin disconnected from {ip_address}")


async def handler(websocket: WebSocketServerProtocol):
    """Main connection handler - routes to client or admin handler."""
    try:
        # Wait for initial authentication message
        message = await asyncio.wait_for(websocket.recv(), timeout=10.0)
        data = json.loads(message)
        
        role = data.get("role")
        
        if role == "client":
            client_id = data.get("client_id")
            name = data.get("name", "Unknown PC")
            if not client_id:
                await websocket.close(1008, "Missing client_id")
                return
            await handle_client(websocket, client_id, name)
            
        elif role == "admin":
            # Simple auth - can be enhanced with password
            await handle_admin(websocket)
            
        else:
            await websocket.close(1008, "Invalid role")
            
    except asyncio.TimeoutError:
        await websocket.close(1008, "Authentication timeout")
    except json.JSONDecodeError:
        await websocket.close(1008, "Invalid authentication message")
    except Exception as e:
        logger.error(f"Handler error: {e}")
        await websocket.close(1011, str(e))


async def main():
    """Start the WebSocket server."""
    await database.init_database()
    
    logger.info("=" * 50)
    logger.info("🎮 PC Club Game Manager Server")
    logger.info("=" * 50)
    logger.info(f"🌐 Starting server on ws://{HOST}:{PORT}")
    
    async with websockets.serve(handler, HOST, PORT):
        logger.info("✅ Server is running. Press Ctrl+C to stop.")
        await asyncio.Future()  # Run forever


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("\n👋 Server stopped")
