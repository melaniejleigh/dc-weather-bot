import os
import asyncio
import aiohttp
import sqlite3
import logging
from datetime import datetime, timezone, date
from zoneinfo import ZoneInfo

import discord
from apscheduler.schedulers.asyncio import AsyncIOScheduler

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger(__name__)

TOKEN       = os.environ["DISCORD_TOKEN_WEATHER"]
CHANNEL_ID  = int(os.environ["DISCORD_CHANNEL_WEATHER_ID"])

LAT, LON    = 38.8726, -77.0105
ET          = ZoneInfo("America/New_York")

SEVERE_EVENT_TYPES = {
    "Tornado Warning",
    "Hurricane Warning",
    "Hurricane Watch",
    "Flash Flood Warning",
    "Winter Storm Warning",
    "Severe Thunderstorm Warning",
    "Blizzard Warning",
    "Ice Storm Warning",
    "Extreme Wind Warning",
}

RAIN_KEYWORDS = {"rain", "shower", "thunderstorm", "drizzle", "storm"}
RAIN_PROB_THRESHOLD = 60

DB_PATH = "weather_alerts.db"


def init_db():
    con = sqlite3.connect(DB_PATH)
    cur = con.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS sent_alerts (
            id   TEXT PRIMARY KEY,
            sent_at TEXT
        )
    """)
    cur.execute("""
        CREATE TABLE IF NOT EXISTS rain_alerts (
            alert_date TEXT PRIMARY KEY
        )
    """)
    con.commit()
    con.close()


def already_sent(alert_id):
    con = sqlite3.connect(DB_PATH)
    row = con.execute("SELECT 1 FROM sent_alerts WHERE id=?", (alert_id,)).fetchone()
    con.close()
    return row is not None


def mark_sent(alert_id):
    con = sqlite3.connect(DB_PATH)
    con.execute(
        "INSERT OR IGNORE INTO sent_alerts (id, sent_at) VALUES (?,?)",
        (alert_id, datetime.now(timezone.utc).isoformat()),
    )
    con.commit()
    con.close()


def rain_alert_sent_today():
    today = date.today().isoformat()
    con = sqlite3.connect(DB_PATH)
    row = con.execute("SELECT 1 FROM rain_alerts WHERE alert_date=?", (today,)).fetchone()
    con.close()
    return row is not None


def mark_rain_alert_today():
    today = date.today().isoformat()
    con = sqlite3.connect(DB_PATH)
    con.execute("INSERT OR IGNORE INTO rain_alerts (alert_date) VALUES (?)", (today,))
    con.commit()
    con.close()


NWS_HEADERS = {
    "User-Agent": "DC-Weather-Bot/1.0 (melaniejleigh@gmail.com)",
    "Accept": "application/geo+json",
}


async def nws_get(session, url, retries=5):
    delay = 2
    for attempt in range(retries):
        try:
            async with session.get(url, headers=NWS_HEADERS, timeout=aiohttp.ClientTimeout(total=20)) as r:
                if r.status == 200:
                    return await r.json()
                if r.status in (500, 503):
                    log.warning("NWS %s returned %d, retry %d/%d in %ds", url, r.status, attempt+1, retries, delay)
                    await asyncio.sleep(delay)
                    delay = min(delay * 2, 60)
                    continue
                log.warning("NWS %s returned unexpected %d", url, r.status)
                return None
        except Exception as exc:
            log.warning("NWS request error (%s), retry %d/%d: %s", url, attempt+1, retries, exc)
            await asyncio.sleep(delay)
            delay = min(delay * 2, 60)
    log.error("NWS %s failed after %d retries", url, retries)
    return None


async def get_forecast_url(session):
    data = await nws_get(session, f"https://api.weather.gov/points/{LAT},{LON}")
    if data:
        return data.get("properties", {}).get("forecastHourly")
    return None


intents = discord.Intents.default()
intents.message_content = True
client = discord.Client(intents=intents)
scheduler = AsyncIOScheduler(timezone="America/New_York")

_forecast_url = None


async def check_severe_alerts():
    channel = client.get_channel(CHANNEL_ID)
    if channel is None:
        log.error("Cannot find channel %d", CHANNEL_ID)
        return

    async with aiohttp.ClientSession() as session:
        data = await nws_get(session, f"https://api.weather.gov/alerts/active?point={LAT},{LON}")

    if not data:
        return

    for feature in data.get("features", []):
        props       = feature.get("properties", {})
        alert_id    = feature.get("id", "")
        event       = props.get("event", "")
        headline    = props.get("headline", "No headline")
        desc        = props.get("description", "No description available.")
        expires_raw = props.get("expires") or props.get("ends") or ""

        if event not in SEVERE_EVENT_TYPES:
            continue
        if already_sent(alert_id):
            continue

        expires_str = "Unknown"
        if expires_raw:
            try:
                exp_dt = datetime.fromisoformat(expires_raw.replace("Z", "+00:00"))
                exp_et = exp_dt.astimezone(ET)
                expires_str = exp_et.strftime("%-I:%M %p ET, %b %-d")
            except Exception:
                expires_str = expires_raw[:16]

        if len(desc) > 1800:
            desc = desc[:1797] + "..."

        embed = discord.Embed(
            title=f"🚨 {event}",
            description=f"**{headline}**\n\n{desc}",
            color=0xE74C3C,
            timestamp=datetime.now(timezone.utc),
        )
        embed.add_field(name="⏰ Expires", value=expires_str, inline=False)
        embed.set_footer(text="Source: National Weather Service")
        await channel.send(embed=embed)
        mark_sent(alert_id)
        log.info("Posted severe alert: %s (%s)", event, alert_id)


async def check_rain_soon():
    global _forecast_url

    if rain_alert_sent_today():
        return

    channel = client.get_channel(CHANNEL_ID)
    if channel is None:
        return

    async with aiohttp.ClientSession() as session:
        if not _forecast_url:
            _forecast_url = await get_forecast_url(session)
        if not _forecast_url:
            log.warning("Could not resolve forecast URL")
            return
        data = await nws_get(session, _forecast_url)

    if not data:
        return

    for period in data.get("properties", {}).get("periods", [])[:2]:
        prob   = period.get("probabilityOfPrecipitation", {}).get("value") or 0
        short  = (period.get("shortForecast") or "").lower()
        detail = (period.get("detailedForecast") or "").lower()

        if prob >= RAIN_PROB_THRESHOLD and any(kw in short or kw in detail for kw in RAIN_KEYWORDS):
            minutes_away = 30
            try:
                start_dt   = datetime.fromisoformat(period.get("startTime", ""))
                now_utc    = datetime.now(timezone.utc)
                if start_dt.tzinfo is None:
                    start_dt = start_dt.replace(tzinfo=timezone.utc)
                delta_mins = int((start_dt - now_utc).total_seconds() / 60)
                minutes_away = max(0, delta_mins)
            except Exception:
                pass

            if minutes_away <= 0:
                time_str = "very soon"
            elif minutes_away < 60:
                time_str = f"about {minutes_away} minutes"
            else:
                hours = minutes_away // 60
                time_str = f"about {hours} hour{{'s' if hours > 1 else ''}}"

            messages = [
                f"🌧️ Heads up — rain looks likely in {time_str}! Might be a great time to get that walk in before the drops start. 🐾",
                f"☔ Rain on the way in {time_str}! If your pup needs a walk, now's your window! 🐕",
                f"🌂 Just a friendly nudge — showers are rolling in in {time_str}. Perfect excuse for a quick lap around the block with your dog! 🐾",
            ]
            msg = messages[date.today().toordinal() % len(messages)]

            embed = discord.Embed(
                description=msg,
                color=0x5B8CDB,
                timestamp=datetime.now(timezone.utc),
            )
            embed.set_footer(text=f"Rain probability: {prob}% · NWS forecast")
            await channel.send(embed=embed)
            mark_rain_alert_today()
            log.info("Posted rain heads-up (prob=%d%%, in ~%d min)", prob, minutes_away)
            return


async def run_all_checks():
    log.info("Running weather checks...")
    await asyncio.gather(check_severe_alerts(), check_rain_soon())


@client.event
async def on_ready():
    log.info("Logged in as %s (id %d)", client.user, client.user.id)
    channel = client.get_channel(CHANNEL_ID)
    if channel:
        embed = discord.Embed(
            description="**DC Weather Bot is online ☀️**\nMonitoring weather for 1345 S Capitol St SW, DC. Checks run every **10 minutes**.\n\nI'll alert you to severe NWS warnings and give you a friendly heads-up when rain is on the way so you can squeeze in that dog walk first! 🐾",
            color=0x5B8CDB,
            timestamp=datetime.now(timezone.utc),
        )
        embed.set_footer(text="Source: National Weather Service (weather.gov)")
        await channel.send(embed=embed)
    await run_all_checks()
    scheduler.add_job(run_all_checks, "interval", minutes=10, id="weather_check")
    scheduler.start()
    log.info("Scheduler started — checking every 10 minutes")


if __name__ == "__main__":
    init_db()
    client.run(TOKEN)
