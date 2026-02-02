"""
Database module for PC Club Game Manager Server
"""
import aiosqlite
import json
from datetime import datetime
from typing import Optional, List, Dict, Any

DATABASE_PATH = "gamefinder.db"


async def init_database():
    """Initialize the database with required tables."""
    async with aiosqlite.connect(DATABASE_PATH) as db:
        await db.execute("""
            CREATE TABLE IF NOT EXISTS clients (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                ip_address TEXT,
                last_seen TIMESTAMP,
                is_online INTEGER DEFAULT 0
            )
        """)
        
        await db.execute("""
            CREATE TABLE IF NOT EXISTS games (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                client_id TEXT NOT NULL,
                name TEXT NOT NULL,
                launcher TEXT,
                install_path TEXT,
                icon_path TEXT,
                detected_at TIMESTAMP,
                FOREIGN KEY (client_id) REFERENCES clients(id),
                UNIQUE(client_id, name, launcher)
            )
        """)
        
        await db.execute("""
            CREATE TABLE IF NOT EXISTS sessions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                client_id TEXT NOT NULL,
                connected_at TIMESTAMP,
                disconnected_at TIMESTAMP,
                FOREIGN KEY (client_id) REFERENCES clients(id)
            )
        """)
        
        await db.commit()
        print("✅ Database initialized successfully")


async def register_client(client_id: str, name: str, ip_address: str) -> bool:
    """Register or update a client."""
    async with aiosqlite.connect(DATABASE_PATH) as db:
        await db.execute("""
            INSERT INTO clients (id, name, ip_address, last_seen, is_online)
            VALUES (?, ?, ?, ?, 1)
            ON CONFLICT(id) DO UPDATE SET
                name = excluded.name,
                ip_address = excluded.ip_address,
                last_seen = excluded.last_seen,
                is_online = 1
        """, (client_id, name, ip_address, datetime.now().isoformat()))
        
        await db.execute("""
            INSERT INTO sessions (client_id, connected_at)
            VALUES (?, ?)
        """, (client_id, datetime.now().isoformat()))
        
        await db.commit()
        return True


async def set_client_offline(client_id: str):
    """Mark a client as offline."""
    async with aiosqlite.connect(DATABASE_PATH) as db:
        await db.execute("""
            UPDATE clients SET is_online = 0, last_seen = ? WHERE id = ?
        """, (datetime.now().isoformat(), client_id))
        
        await db.execute("""
            UPDATE sessions SET disconnected_at = ?
            WHERE client_id = ? AND disconnected_at IS NULL
        """, (datetime.now().isoformat(), client_id))
        
        await db.commit()


async def update_client_games(client_id: str, games: List[Dict[str, Any]]):
    """Update the games list for a client."""
    async with aiosqlite.connect(DATABASE_PATH) as db:
        # Remove old games for this client
        await db.execute("DELETE FROM games WHERE client_id = ?", (client_id,))
        
        # Insert new games
        for game in games:
            await db.execute("""
                INSERT INTO games (client_id, name, launcher, install_path, icon_path, detected_at)
                VALUES (?, ?, ?, ?, ?, ?)
            """, (
                client_id,
                game.get('name', 'Unknown'),
                game.get('launcher', 'Unknown'),
                game.get('install_path', ''),
                game.get('icon_path', ''),
                datetime.now().isoformat()
            ))
        
        await db.execute("""
            UPDATE clients SET last_seen = ? WHERE id = ?
        """, (datetime.now().isoformat(), client_id))
        
        await db.commit()


async def get_all_clients() -> List[Dict[str, Any]]:
    """Get all registered clients."""
    async with aiosqlite.connect(DATABASE_PATH) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute("SELECT * FROM clients ORDER BY name") as cursor:
            rows = await cursor.fetchall()
            return [dict(row) for row in rows]


async def get_client_games(client_id: str) -> List[Dict[str, Any]]:
    """Get all games for a specific client."""
    async with aiosqlite.connect(DATABASE_PATH) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(
            "SELECT * FROM games WHERE client_id = ? ORDER BY name",
            (client_id,)
        ) as cursor:
            rows = await cursor.fetchall()
            return [dict(row) for row in rows]


async def get_all_clients_with_games() -> List[Dict[str, Any]]:
    """Get all clients with their games."""
    clients = await get_all_clients()
    for client in clients:
        client['games'] = await get_client_games(client['id'])
    return clients


async def search_games(query: str) -> List[Dict[str, Any]]:
    """Search games across all clients."""
    async with aiosqlite.connect(DATABASE_PATH) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute("""
            SELECT g.*, c.name as client_name 
            FROM games g
            JOIN clients c ON g.client_id = c.id
            WHERE g.name LIKE ?
            ORDER BY g.name
        """, (f"%{query}%",)) as cursor:
            rows = await cursor.fetchall()
            return [dict(row) for row in rows]
