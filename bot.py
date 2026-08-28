import asyncio
import logging
import sqlite3
import time
from telethon import TelegramClient, events
from telethon.errors import FloodWaitError

# System Configuration (Configured with your credentials and Admin ID)
API_ID = 37466369
API_HASH = 'b674b142b2f7e7cfe13901079e410100'
ADMIN_ID = 8673191932  

# Mutable Runtime States (Can be modified live via C2 commands)
runtime_config = {
    "promo_text": "~DMM FOR WORK",
    "post_interval": 300,  # 5 minutes
    "is_paused": False
}

START_TIME = time.time()

# Logging Configuration
logging.basicConfig(
    format="[%(asctime)s] [%(levelname)s] [%(name)s]: %(message)s",
    level=logging.INFO,
    handlers=[
        logging.FileHandler("micro_service_c2.log", encoding="utf-8"),
        logging.StreamHandler()
    ]
)
logger = logging.Logger("C2Orchestrator")

client = TelegramClient('c2_master_node', API_ID, API_HASH)

# Persistent SQLite State & Queue Store
db_conn = sqlite3.connect("c2_cluster_state.db", check_same_thread=False)
db_cursor = db_conn.cursor()
db_cursor.execute("""
    CREATE TABLE IF NOT EXISTS cluster_queue (
        group_id INTEGER PRIMARY KEY,
        group_name TEXT,
        status TEXT DEFAULT 'PENDING',
        last_attempt DATETIME
    )
""")
db_conn.commit()

async def sync_targets():
    dialogs = await client.get_dialogs()
    added = 0
    for d in dialogs:
        if d.is_group or d.is_channel:
            db_cursor.execute(
                "INSERT OR IGNORE INTO cluster_queue (group_id, group_name, status) VALUES (?, ?, 'PENDING')",
                (d.id, d.title)
            )
            if db_cursor.rowcount > 0:
                added += 1
    db_conn.commit()
    logger.info(f"Target sync complete. Discovered {added} new channels/groups.")

# --- Remote Command & Control (C2) Handlers ---

@client.on(events.NewMessage(pattern=r'/c2_status', outgoing=True))
async def c2_status(event):
    if event.sender_id != ADMIN_ID:
        return
    uptime = round((time.time() - START_TIME) / 60, 2)
    db_cursor.execute("SELECT status, COUNT(*) FROM cluster_queue GROUP BY status")
    q_stats = "\n".join([f"• `{row[0]}`: {row[1]}" for row in db_cursor.fetchall()]) or "Empty"
    
    await event.edit(
        f"🛡️ **C2 Master Node Telemetry**\n"
        f"⏱️ Uptime: `{uptime} mins`\n"
        f"⏸️ System Paused: `{runtime_config['is_paused']}`\n"
        f"💬 Active Text: `{runtime_config['promo_text']}`\n"
        f"⏳ Interval: `{runtime_config['post_interval']}s`\n\n"
        f"📊 **Queue Metrics:**\n{q_stats}"
    )

@client.on(events.NewMessage(pattern=r'/c2_settext (.+)', outgoing=True))
async def c2_settext(event):
    if event.sender_id != ADMIN_ID:
        return
    new_text = event.pattern_match.group(1)
    runtime_config["promo_text"] = new_text
    await event.edit(f"✅ Successfully updated broadcast message text to:\n`{new_text}`")
    logger.warning(f"Admin updated promo text dynamically: {new_text}")

@client.on(events.NewMessage(pattern=r'/c2_toggle', outgoing=True))
async def c2_toggle(event):
    if event.sender_id != ADMIN_ID:
        return
    runtime_config["is_paused"] = not runtime_config["is_paused"]
    state_str = "PAUSED 🛑" if runtime_config["is_paused"] else "RESUMED ▶️"
    await event.edit(f"⚙️ Automation loop status changed to: **{state_str}**")
    logger.warning(f"Automation execution state toggled: {state_str}")

@client.on(events.NewMessage(pattern=r'/ping', outgoing=True))
async def ping_handler(event):
    latency = round((time.time() - event.date.timestamp()) * 1000, 2)
    await event.edit(f"🏓 C2 Link Active! Latency: `{latency}ms`")

# --- Background Broadcasting Daemon ---

async def broadcast_daemon():
    await client.start()
    logger.info("C2 Micro-Service Daemon online and listening for command vectors.")
    await sync_targets()

    while True:
        if runtime_config["is_paused"]:
            await asyncio.sleep(10)
            continue

        db_cursor.execute("SELECT group_id, group_name FROM cluster_queue WHERE status = 'PENDING' LIMIT 1")
        row = db_cursor.fetchone()

        if not row:
            logger.info("Queue exhausted. Re-scanning groups in 5 minutes...")
            await asyncio.sleep(300)
            await sync_targets()
            continue

        g_id, g_name = row
        db_cursor.execute("UPDATE cluster_queue SET status = 'PROCESSING' WHERE group_id = ?", (g_id,))
        db_conn.commit()

        try:
            await client.send_message(g_id, runtime_config["promo_text"])
            
            db_cursor.execute("UPDATE cluster_queue SET status = 'COMPLETED', last_attempt = CURRENT_TIMESTAMP WHERE group_id = ?", (g_id,))
            db_conn.commit()
            logger.info(f"Broadcast successful -> '{g_name}' ({g_id})")

        except FloodWaitError as fwe:
            logger.warning(f"Flood limit reached. Backing off for {fwe.seconds} seconds.")
            db_cursor.execute("UPDATE cluster_queue SET status = 'PENDING' WHERE group_id = ?", (g_id,))
            db_conn.commit()
            await asyncio.sleep(fwe.seconds)
            
        except Exception as err:
            logger.error(f"Transmission failed for '{g_name}': {err}")
            db_cursor.execute("UPDATE cluster_queue SET status = 'FAILED' WHERE group_id = ?", (g_id,))
            db_conn.commit()

        await asyncio.sleep(runtime_config["post_interval"])

if __name__ == "__main__":
    loop = asyncio.get_event_loop()
    try:
        loop.run_until_complete(broadcast_daemon())
    except KeyboardInterrupt:
        logger.info("Micro-service cluster terminated securely by operator.")
