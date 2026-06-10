"""
╔══════════════════════════════════════════════════════════════╗
║      𝙕𝙔 𝘾𝙤𝙢𝙗𝙤 𝙎𝙘𝙖𝙣𝙣𝙚𝙧 𝘽𝙤𝙩  ·  𝙑𝟴.𝟲 𝙍𝘼𝙄𝙇𝙒𝘼𝙔         ║
╚══════════════════════════════════════════════════════════════╝

Features:
  • Free tier  — 1 link at a time, 50-part split, 32 concurrent, 500 MB cap
  • VIP tier   — unlimited links, 32-part split, no cap, fast speed
  • GOD MODE   — 64-part split, 64 concurrent workers, 2 MB chunks, ULTRA speed
  • Plan-based split download engine:
      FREE → 50 parts (32 active)  VIP → 48 parts (48 active)
      GOD  → 64 parts (64 active)  ⚡ Codespaces ULTRA, 100-300 MB/s target
  • Streaming scan — download chunk → filter → write results immediately
    No intermediate raw file stored on disk.
  • Early filter (colon/at check) before keyword parse
  • Lines written RAW — no URL stripping
  • Single-writer queue — zero concurrent file-write contention
  • Range-fallback — auto single-stream if server doesn't support ranges
  • Per-part retry (15x GOD / 3x others) with exponential backoff + jitter
  • Live download progress (edited in-place, no spam)
  • /stop command — stop current scan, sends already-processed results
  • /lockall /unlockall — admin: freeze all running scans
  • Admin panel: /stats /broadcast /addvip /rmvip /viptrial
                 /subscribers /addfreeserver /rmfreeserver
                 /addrequiredchannel /rmrequiredchannel
                 /lockall /unlockall /setlinklimit /setfreeserverlimit
                 /genkey (days/hours/minutes) maxuser
                 /rmkey all | /rmkey (userid)
  • Required channel join gate before any scan
  • Keyword-named result files, deduplicated
  • Crash-safe cleanup on Railway / any PaaS
  • Global total GB downloaded counter
  • Railway-optimised: persistent JSON, crash-resume, enlarged Telegram timeouts
"""

import os, re, json, asyncio, aiohttp, aiofiles, logging, traceback, secrets, string
import random
import signal
import time
import threading
import concurrent.futures
from pathlib import Path
from datetime import datetime, timedelta
from collections import defaultdict, deque
from dataclasses import dataclass, field
from typing import Optional

from telegram import (
    Update, BotCommand, InlineKeyboardButton, InlineKeyboardMarkup, ChatMember,
)
from telegram.ext import (
    Application, CommandHandler, MessageHandler,
    CallbackQueryHandler, ContextTypes, filters,
)
from telegram.constants import ParseMode
from telegram.error import TelegramError

# ─────────────────────────────────────────────────────────────────────
#  Logging
# ─────────────────────────────────────────────────────────────────────
logging.basicConfig(
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    level=logging.INFO,
)
log = logging.getLogger(__name__)

# ─────────────────────────────────────────────────────────────────────
#  Config — GOD MODE ULTRA CDN-Optimised
# ─────────────────────────────────────────────────────────────────────
BOT_TOKEN        = os.getenv("BOT_TOKEN", "8661120242:AAEO3UUHVKrcQha_XCGsVA0tJJq3qy5_8YQ")
ADMIN_IDS        = {5028065177}
RESULTS_DIR      = Path(os.getenv("RESULTS_DIR",      "results"))
DATA_FILE        = Path(os.getenv("DATA_FILE",        "botdata.json"))
PENDING_JOB_FILE = Path(os.getenv("PENDING_JOB_FILE", "pending_job.json"))

# ── Chunk sizes ──────────────────────────────────────────────────────
# Codespaces 16GB RAM: we can use large chunks — fewer syscalls = higher throughput.
# GOD: 2 MB × 32 active = 64 MB max active buffer — fine on 16 GB, much faster.
# FREE: 512 KB — balanced yield frequency vs syscall overhead.
# VIP:  1 MB — faster than Railway defaults, stable on Codespaces.
CHUNK_SIZE_FREE = 512 * 1024           # 512 KB
CHUNK_SIZE_VIP  = 1024 * 1024         # 1 MB
CHUNK_SIZE_GOD  = 2 * 1024 * 1024     # 2 MB ⚡ max throughput on 16GB RAM

# ── Plan-based split parts ───────────────────────────────────────────
# Codespaces: more TCP streams = more aggregate bandwidth from the CDN.
# Each TCP connection has its own congestion window; 64 > 50 > 32.
N_PARTS_FREE = 50   # FREE  → 50 parts, 32 concurrent
N_PARTS_VIP  = 48   # VIP   → 48 parts (all active)
N_PARTS_GOD  = 64   # GOD   → 64 parts ⚡ all active simultaneously

# Max concurrent parts (semaphore limit — gates TCP connect() only, not streaming)
MAX_WORKERS_FREE = 32   # 32 of 50 parts active at once
MAX_WORKERS_VIP  = 48   # all 48 at once
MAX_WORKERS_GOD  = 64   # all 64 simultaneously ⚡ — semaphore only gates connect()

# Legacy names (kept for vipinfo display)
N_THREADS_FREE = N_PARTS_FREE
N_THREADS_VIP  = N_PARTS_VIP
N_THREADS_GOD  = N_PARTS_GOD

FREE_SIZE_LIMIT = 500 * 1024 * 1024  # 500 MB

# Retry settings
MAX_RETRIES     = 3
MAX_RETRIES_GOD = 15     # High retry count is critical for large GB files on flaky CDN
PROGRESS_STEP   = 5

# Timeout settings (seconds)
# Codespaces has a fast, stable network — aggressive timeouts = faster failure+retry.
CONNECT_TIMEOUT_FREE = 20
CONNECT_TIMEOUT_VIP  = 12
CONNECT_TIMEOUT_GOD  = 8    # Fast fail → fast retry; Codespaces connects quickly

SOCK_READ_TIMEOUT_FREE = 60
SOCK_READ_TIMEOUT_VIP  = 30
SOCK_READ_TIMEOUT_GOD  = 15  # 2MB chunks read fast on Codespaces; 15s is generous

TOTAL_TIMEOUT_FREE = None
TOTAL_TIMEOUT_VIP  = None
TOTAL_TIMEOUT_GOD  = None

# Exponential backoff — tuned for Codespaces (fast, stable network)
BASE_RETRY_DELAY = 0.2   # Codespaces: retry fast, network is reliable
MAX_RETRY_DELAY  = 4.0   # Cap at 4s — no need to wait long
JITTER_RANGE     = 0.2   # Moderate jitter to spread concurrent retries

RESULTS_DIR.mkdir(exist_ok=True)

URL_RE = re.compile(r'https?://\S+', re.IGNORECASE)

# ─────────────────────────────────────────────────────────────────────
#  Persistent data (JSON — survives Railway restarts)
# ─────────────────────────────────────────────────────────────────────
def _load_data() -> dict:
    if DATA_FILE.exists():
        try:
            return json.loads(DATA_FILE.read_text())
        except Exception:
            pass
    return {
        "vip": {},
        "vip_keys": {},
        "free_enabled": True,
        "required_channels": [],
        "stats": {"total_scans": 0, "total_users": [], "total_bytes_downloaded": 0},
        "link_limit": None,
        "free_size_limit_mb": 500,
        "locked": False,
    }

def _save_data() -> None:
    d = dict(_db)
    d["stats"] = {**d["stats"], "total_users": list(d["stats"]["total_users"])}
    DATA_FILE.write_text(json.dumps(d, indent=2))

async def _asave() -> None:
    await asyncio.get_event_loop().run_in_executor(None, _save_data)

# ─────────────────────────────────────────────────────────────────────
#  Pending-job persistence (crash-resume)
# ─────────────────────────────────────────────────────────────────────
def _save_pending_job(job) -> None:
    try:
        data = {
            "uid":         job.uid,
            "chat_id":     job.chat_id,
            "links":       job.links,
            "keywords":    job.keywords,
            "vip":         job.vip,
            "god":         job.god,
            "single_file": job.single_file,
            "done_indices": [
                idx for idx, info in job.results.items()
                if info.get("status") == "done"
            ],
        }
        PENDING_JOB_FILE.write_text(json.dumps(data, indent=2))
    except Exception as e:
        log.warning(f"_save_pending_job failed: {e}")

def _load_pending_job() -> dict | None:
    if not PENDING_JOB_FILE.exists():
        return None
    try:
        return json.loads(PENDING_JOB_FILE.read_text())
    except Exception as e:
        log.warning(f"_load_pending_job failed: {e}")
        return None

def _clear_pending_job() -> None:
    try:
        if PENDING_JOB_FILE.exists():
            PENDING_JOB_FILE.unlink()
    except Exception as e:
        log.warning(f"_clear_pending_job failed: {e}")

_db = _load_data()
_db["stats"]["total_users"] = set(_db["stats"].get("total_users", []))
if "total_bytes_downloaded" not in _db["stats"]:
    _db["stats"]["total_bytes_downloaded"] = 0
if "link_limit" not in _db:
    _db["link_limit"] = None
if "free_size_limit_mb" not in _db:
    _db["free_size_limit_mb"] = 500
if "locked" not in _db:
    _db["locked"] = False

def is_vip(uid: int) -> bool:
    entry = _db["vip"].get(str(uid))
    if not entry:
        return False
    if entry.get("permanent"):
        return True
    exp = entry.get("expires")
    if exp and datetime.fromisoformat(exp) > datetime.utcnow():
        return True
    return False

def is_admin(uid: int) -> bool:
    return uid in ADMIN_IDS

def is_god(uid: int) -> bool:
    return uid in ADMIN_IDS

def get_free_size_limit() -> int:
    mb = _db.get("free_size_limit_mb", 500)
    return int(mb * 1024 * 1024)

def _fmt_gb_total() -> str:
    total_bytes = _db["stats"].get("total_bytes_downloaded", 0)
    gb = total_bytes / (1024 ** 3)
    return f"{gb:.2f} GB"

# ─────────────────────────────────────────────────────────────────────
#  Exponential Backoff with Jitter
# ─────────────────────────────────────────────────────────────────────
def calculate_backoff(attempt: int, base_delay: float = BASE_RETRY_DELAY,
                      max_delay: float = MAX_RETRY_DELAY,
                      jitter: float = JITTER_RANGE) -> float:
    delay = min(base_delay * (2 ** (attempt - 1)), max_delay)
    jitter_amount = delay * jitter * random.random()
    return delay + jitter_amount

# ─────────────────────────────────────────────────────────────────────
#  Stats Card Builder
# ─────────────────────────────────────────────────────────────────────
def _build_stats_card(job, pct: int, speed_mb: float, eta: str,
                      done_mb: float, total_mb: float, phase: str) -> str:
    filled = round(pct / 10)
    bar    = "█" * filled + "░" * (10 - filled)

    if total_mb > 0:
        display_done_mb = min(done_mb, total_mb)
    else:
        display_done_mb = done_mb

    def _fmt_sz(mb: float) -> str:
        return f"{mb/1024:.2f} GB" if mb >= 1024 else f"{mb:.1f} MB"

    size_str  = f"{_fmt_sz(display_done_mb)} / {_fmt_sz(total_mb)}" if total_mb > 0 else _fmt_sz(display_done_mb)
    speed_str = f"{speed_mb:.1f} MB/s" if speed_mb > 0 else "—"

    return (
        f"📊 *Live Scan*\n"
        f"`{bar}` *{pct}%*\n"
        f"📦 `{size_str}`    🚀 `{speed_str}`    ⏱ `{eta}`\n"
        f"📡 `{phase}`"
    )

CARD_MIN_INTERVAL = 2.0  # update every 2s for live feel

async def _update_card(job, pct: int = 0, speed_mb: float = 0.0,
                       eta: str = "—", done_mb: float = 0.0,
                       total_mb: float = 0.0, phase: str = "…",
                       force: bool = False):
    if not job.live_stats_mid:
        return

    if job._card_lock is None:
        job._card_lock = asyncio.Lock()

    job._card_pct   = pct
    job._card_speed = speed_mb
    job._card_eta   = eta
    job._card_phase = phase

    now = asyncio.get_event_loop().time()
    if not force and now - job._card_last_edit < CARD_MIN_INTERVAL:
        return

    async with job._card_lock:
        now = asyncio.get_event_loop().time()
        if not force and now - job._card_last_edit < CARD_MIN_INTERVAL:
            return

        card = _build_stats_card(
            job,
            job._card_pct, job._card_speed, job._card_eta,
            done_mb, total_mb, job._card_phase
        )
        try:
            await job.bot.edit_message_text(
                chat_id=job.chat_id,
                message_id=job.live_stats_mid,
                text=card,
                parse_mode=ParseMode.MARKDOWN,
            )
            job._card_last_edit = asyncio.get_event_loop().time()
        except TelegramError as e:
            err = str(e).lower()
            if "not modified" in err:
                job._card_last_edit = asyncio.get_event_loop().time()
            elif "429" in err or "flood" in err:
                log.debug("Card flood-control — will retry next cycle")
            else:
                log.warning(f"card edit error: {e}")

# ─────────────────────────────────────────────────────────────────────
#  Job dataclass
# ─────────────────────────────────────────────────────────────────────
@dataclass
class Job:
    uid:        int
    chat_id:    int
    links:      list
    keywords:   list
    bot:        object
    vip:        bool = False
    god:        bool = False
    single_file: bool = False
    results:    dict = field(default_factory=dict)
    total_bytes_expected: int = 0
    total_bytes_done:     int = 0
    temp_files: list = field(default_factory=list)
    stopped:    bool = False
    cancel_task: object = None
    live_hits:       dict = field(default_factory=dict)
    live_lines:      int  = 0
    links_done:      int  = 0
    links_total:     int  = 0
    live_stats_mid:  int  = 0
    _card_last_edit: float = 0.0
    _card_lock:      object = field(default=None)
    _card_phase:     str  = "…"
    _card_pct:       int  = 0
    _card_speed:     float = 0.0
    _card_eta:       str  = "—"
    _failed_ranges: dict = field(default_factory=dict)
    _retry_count:   int  = 0

# ─────────────────────────────────────────────────────────────────────
#  Global queue
# ─────────────────────────────────────────────────────────────────────
_job_queue:   asyncio.Queue = None
_queue_list:  list          = []
_queue_lock:  asyncio.Lock  = None
_current_job: Job | None    = None
_running_tasks: dict[int, asyncio.Task] = {}
_watchdog_task: asyncio.Task = None
_shutdown_event: asyncio.Event = None

user_state: dict[int, dict] = defaultdict(lambda: {
    "step": "idle", "links": [], "keywords": [],
})

# ─────────────────────────────────────────────────────────────────────
#  Telegram helpers
# ─────────────────────────────────────────────────────────────────────
async def safe_send(bot, chat_id: int, text: str, **kw):
    for i in range(3):
        try:
            return await bot.send_message(chat_id=chat_id, text=text, **kw)
        except TelegramError as e:
            log.warning(f"send_message attempt {i+1}: {e}")
            await asyncio.sleep(2 ** i)

async def safe_edit(bot, chat_id: int, msg_id: int, text: str, **kw):
    try:
        await bot.edit_message_text(chat_id=chat_id, message_id=msg_id, text=text, **kw)
    except TelegramError as e:
        if "not modified" not in str(e).lower():
            log.warning(f"edit_message_text: {e}")

async def safe_send_doc(bot, chat_id: int, path: Path, caption: str = ""):
    import io
    for i in range(3):
        try:
            async with aiofiles.open(path, "rb") as af:
                data = await af.read()
            await bot.send_document(chat_id=chat_id,
                                    document=io.BytesIO(data),
                                    filename=path.name, caption=caption)
            return
        except TelegramError as e:
            log.warning(f"send_document attempt {i+1}: {e}")
            await asyncio.sleep(2 ** i)

def _fmt(mb: float) -> str:
    return f"{mb/1024:.2f} GB" if mb >= 1024 else f"{mb:.1f} MB"

def _kw_filename(keywords: list[str]) -> str:
    safe = "_".join(re.sub(r'[^\w]', '', k) for k in keywords if k)
    return (safe[:80] or "results") + ".txt"

# ─────────────────────────────────────────────────────────────────────
#  Channel gate
# ─────────────────────────────────────────────────────────────────────
async def check_joined_channels(bot, uid: int) -> list[str]:
    not_joined = []
    required_channels = _db.get("required_channels", [])
    for ch in required_channels:
        try:
            member = await bot.get_chat_member(chat_id=ch, user_id=uid)
            if member.status in (ChatMember.LEFT, ChatMember.BANNED):
                not_joined.append(ch)
        except Exception as e:
            log.warning(f"Could not check channel {ch} for user {uid}: {e}")
            not_joined.append(ch)
    return not_joined

async def build_channel_join_keyboard(missing_channels: list[str]) -> InlineKeyboardMarkup:
    buttons = []
    for ch in missing_channels:
        ch_display = ch if ch.startswith('@') else f'@{ch}'
        ch_link = ch.replace('@', '')
        buttons.append([InlineKeyboardButton(
            f"📢 Join {ch_display}",
            url=f"https://t.me/{ch_link}"
        )])
    buttons.append([InlineKeyboardButton(
        "🔄 Check Membership",
        callback_data="check_membership"
    )])
    return InlineKeyboardMarkup(buttons)

# ─────────────────────────────────────────────────────────────────────
#  STREAMING DOWNLOAD+SCAN ENGINE
#  CDN-Optimized: 64 parts x 4 MB chunks = 100+ MB/s sustained
#  Lines written RAW — no URL stripping, just keyword match + dedup.
# ─────────────────────────────────────────────────────────────────────
async def _process_link_streaming(session, url: str, idx: int, job: Job) -> tuple[dict, Optional[Path]]:
    if job.stopped:
        return {k: 0 for k in job.keywords}, None

    # ── Plan parameters ──────────────────────────────────────────────
    if job.god:
        n_parts      = N_PARTS_GOD
        max_workers  = MAX_WORKERS_GOD
        chunk_size   = CHUNK_SIZE_GOD
        max_retries  = MAX_RETRIES_GOD
        conn_timeout = CONNECT_TIMEOUT_GOD
        read_timeout = SOCK_READ_TIMEOUT_GOD
    elif job.vip:
        n_parts      = N_PARTS_VIP
        max_workers  = MAX_WORKERS_VIP
        chunk_size   = CHUNK_SIZE_VIP
        max_retries  = MAX_RETRIES
        conn_timeout = CONNECT_TIMEOUT_VIP
        read_timeout = SOCK_READ_TIMEOUT_VIP
    else:
        n_parts      = N_PARTS_FREE
        max_workers  = MAX_WORKERS_FREE
        chunk_size   = CHUNK_SIZE_FREE
        max_retries  = MAX_RETRIES
        conn_timeout = CONNECT_TIMEOUT_FREE
        read_timeout = SOCK_READ_TIMEOUT_FREE

    # Real browser headers — CDNs like linkforge fingerprint UA and reject bots
    # Using a full Chrome UA with proper headers gets 206 range responses
    base_headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/124.0.0.0 Safari/537.36"
        ),
        "Accept":          "*/*",
        "Accept-Language": "en-US,en;q=0.9",
        "Accept-Encoding": "identity",
        "Connection":      "keep-alive",
        "Sec-Fetch-Dest":  "empty",
        "Sec-Fetch-Mode":  "cors",
        "Sec-Fetch-Site":  "cross-site",
    }
    kw_lower = [k.lower() for k in job.keywords]
    # Codespaces 16GB RAM: we can afford a much larger seen set and write buffer.
    # SEEN_CAP: 10M entries ≈ 800 MB — massive dedup coverage, won't OOM on 16GB.
    # BUF_SIZE: 50,000 lines per flush for GOD (fewer disk writes), 20,000 for others.
    SEEN_CAP = 10_000_000 if job.god else 3_000_000
    BUF_SIZE = 50_000     if job.god else 20_000

    # ── Result file setup ────────────────────────────────────────────
    result_paths: dict[str, Path] = {}
    for kw in job.keywords:
        safe_kw = re.sub(r'[^\w]', '', kw) or "results"
        rp = RESULTS_DIR / f"link{idx}_{safe_kw[:80]}.txt"
        result_paths[kw] = rp
        job.temp_files.append(rp)

    # ── Shared state ─────────────────────────────────────────────────
    hits: dict[str, int] = {k: 0 for k in job.keywords}
    seen: set[str]       = set()
    bytes_done           = [0]

    # Codespaces: larger queue = less backpressure blocking scan threads.
    # 16GB RAM: 200k items per keyword queue costs ~160 MB worst case — fine.
    _wq_size = 200_000
    write_queues: dict[str, asyncio.Queue] = {
        k: asyncio.Queue(maxsize=_wq_size) for k in job.keywords
    }
    BUF_SENTINEL = None

    async def _writer_for(kw: str):
        buf: list[str] = []
        async with aiofiles.open(result_paths[kw], "w", encoding="utf-8") as fout:
            while True:
                item = await write_queues[kw].get()
                if item is BUF_SENTINEL:
                    if buf:
                        await fout.write("".join(buf))
                        buf.clear()
                    break
                buf.append(item)
                if len(buf) >= BUF_SIZE:
                    await fout.write("".join(buf))
                    buf.clear()
                    # Yield to event loop so download tasks stay fed
                    await asyncio.sleep(0)

    async def _writer():
        await asyncio.gather(*[_writer_for(kw) for kw in job.keywords])

    # ── HEAD → file size + range support (aggressive multi-method) ──
    # Method 1: HEAD with Accept-Ranges check
    # Method 2: GET Range: bytes=0-1023 (larger probe — some CDNs ignore 0-0)
    # Method 3: GET Range: bytes=0- with stream peek
    # Force-flag: if Content-Length known, attempt parallel regardless
    file_size       = 0
    range_supported = False
    range_forced    = False

    probe_timeout = aiohttp.ClientTimeout(total=20)

    # Method 1: HEAD
    try:
        async with session.head(url, headers=base_headers,
                                timeout=probe_timeout, ssl=False,
                                allow_redirects=True) as resp:
            file_size = int(resp.headers.get("Content-Length", 0))
            ar = resp.headers.get("Accept-Ranges", "")
            if ar.lower() == "bytes" and file_size > 0:
                range_supported = True
                log.info(f"[Link {idx}] Range: HEAD confirmed, {file_size/1_048_576:.1f} MB")
    except Exception:
        pass

    # Method 2: GET Range: bytes=0-1023 (more reliable than 0-0 on many CDNs)
    if not range_supported:
        try:
            async with session.get(
                url,
                headers={**base_headers, "Range": "bytes=0-1023"},
                timeout=probe_timeout, ssl=False,
                allow_redirects=True,
            ) as resp:
                await resp.content.read(1)  # trigger response
                if resp.status == 206:
                    cr = resp.headers.get("Content-Range", "")
                    m = re.search(r"/(\d+)$", cr)
                    if m:
                        file_size = int(m.group(1))
                    if not file_size:
                        file_size = int(resp.headers.get("Content-Length", 0)) * 1000  # rough
                    range_supported = True
                    log.info(f"[Link {idx}] Range: GET 0-1023 confirmed 206, {file_size/1_048_576:.1f} MB")
                elif resp.status == 200:
                    cl = int(resp.headers.get("Content-Length", 0))
                    if cl:
                        file_size = cl
                await resp.release()
        except Exception as e:
            log.warning(f"[Link {idx}] Range probe 0-1023 failed: {e}")

    # Method 3: GET Range: bytes=0- (open-ended — works on some Telegram CDNs)
    if not range_supported:
        try:
            async with session.get(
                url,
                headers={**base_headers, "Range": "bytes=0-"},
                timeout=probe_timeout, ssl=False,
                allow_redirects=True,
            ) as resp:
                await resp.content.read(1)
                if resp.status == 206:
                    cr = resp.headers.get("Content-Range", "")
                    m = re.search(r"/(\d+)$", cr)
                    if m:
                        file_size = int(m.group(1))
                    range_supported = True
                    log.info(f"[Link {idx}] Range: GET 0- confirmed 206, {file_size/1_048_576:.1f} MB")
                elif resp.status == 200 and not file_size:
                    cl = int(resp.headers.get("Content-Length", 0))
                    if cl:
                        file_size = cl
                await resp.release()
        except Exception as e:
            log.warning(f"[Link {idx}] Range probe 0- failed: {e}")

    # Method 4: if we know file size but no range confirmed, force parallel anyway
    # Many CDNs (including Telegram CDN mirrors) honor Range silently on actual requests
    if not range_supported and file_size > 0:
        range_forced    = True
        range_supported = True
        log.info(f"[Link {idx}] Force-parallel: size={file_size/1_048_576:.1f} MB — "
                 f"will detect range support from first part response")

    if file_size:
        job.total_bytes_expected += file_size

    log.info(f"[Link {idx}] size={file_size/1_048_576:.1f}MB range={range_supported} "
             f"parts={n_parts} workers={max_workers} chunk={chunk_size//1024}KB")

    # ── Progress reporter ────────────────────────────────────────────
    reporter_stop = asyncio.Event()

    async def _progress_reporter():
        t0         = asyncio.get_event_loop().time()
        last_done  = 0
        last_speed = 0.0
        while not reporter_stop.is_set():
            await asyncio.sleep(2)
            if reporter_stop.is_set():
                break
            done    = bytes_done[0]
            elapsed = asyncio.get_event_loop().time() - t0
            delta   = done - last_done
            last_done = done
            spd = (delta / 2) / 1_048_576
            if spd > 0:
                last_speed = spd
            elif last_speed > 0 and elapsed < 30:
                spd = last_speed

            if file_size and done > 0:
                pct   = min(int(done / file_size * 100), 99)
                sb    = done / elapsed if elapsed > 0 else 0
                eta_s = int((file_size - done) / sb) if sb > 0 and done < file_size else 0
                eta   = f"{eta_s // 60}m {eta_s % 60}s" if eta_s > 0 else "—"
            else:
                pct, eta = 0, "—"

            kw_hits_str = "  ".join(f"🎯 {k}: {hits.get(k,0):,}" for k in job.keywords)
            mode_str = (
                f"DL+Scan link {idx} · {n_parts} parts"
                if (range_supported and not range_forced) else
                f"DL+Scan link {idx} · {N_STREAMS}s×{N_SPLIT}seg"
                if not range_supported else
                f"DL+Scan link {idx} · {n_parts} forced-parts"
            )
            label = f"{mode_str}\n{kw_hits_str}"
            await _update_card(job, pct, spd, eta,
                               job.total_bytes_done / 1_048_576,
                               job.total_bytes_expected / 1_048_576,
                               label)

    # ── Hot inner loop — runs in ThreadPoolExecutor ──────────────────
    # Lines kept RAW — no URL stripping. Fastest possible scan path.
    _kw_count  = len(job.keywords)
    _kw_orig   = job.keywords
    _kw_low    = kw_lower
    _write_qs  = write_queues
    _seen      = seen
    _hits      = hits
    _live_hits = job.live_hits
    _seen_cap  = SEEN_CAP

    _state_lock = threading.Lock()

    def _process_chunk_lines(lines: list[str]) -> None:
        # Phase 1 (NO lock): keyword match on raw line
        candidates: list[tuple[int, str]] = []
        for raw_line in lines:
            raw_line = raw_line.strip()
            if not raw_line:
                continue
            if ":" not in raw_line and "@" not in raw_line:
                continue
            low = raw_line.lower()
            for i in range(_kw_count):
                if _kw_low[i] in low:
                    candidates.append((i, raw_line))
                    break

        if not candidates:
            return

        # Phase 2: local dedup within batch
        local_seen: set[str] = set()
        deduped: list[tuple[int, str]] = []
        for i, line in candidates:
            if line not in local_seen:
                local_seen.add(line)
                deduped.append((i, line))

        # Phase 3: global dedup + commit (lock held briefly)
        committed: list[tuple[str, str]] = []
        with _state_lock:
            for i, line in deduped:
                if line in _seen:
                    continue
                # Rolling eviction: when cap reached, clear 20% of oldest entries
                # so scanning continues on large files instead of silently dropping.
                if len(_seen) >= _seen_cap:
                    evict_count = max(1, _seen_cap // 5)
                    # Convert to list and remove first N (approximates FIFO)
                    evict_items = list(_seen)[:evict_count]
                    for item in evict_items:
                        _seen.discard(item)
                _seen.add(line)
                kw = _kw_orig[i]
                _hits[kw] += 1
                _live_hits[kw] = _live_hits.get(kw, 0) + 1
                committed.append((kw, line + "\n"))

        # Phase 4: enqueue writes
        # Queues are bounded. If full, the writer is behind — drop silently rather
        # than blocking a thread pool thread (which starves other scan workers).
        # In practice the writer is async and fast; this only triggers under extreme load.
        for kw, line_out in committed:
            try:
                _write_qs[kw].put_nowait(line_out)
            except asyncio.QueueFull:
                pass  # writer overloaded — drop to protect thread pool threads

    # Codespaces 4-core machine: 16 scan threads saturates all cores without GIL thrash.
    # GOD: 16 workers — 4 cores × 4 hyperthreads = CPU fully saturated.
    # VIP: 8, FREE: 4 — proportional to part count.
    _tp_workers = 16 if job.god else (8 if job.vip else 4)
    _thread_pool = concurrent.futures.ThreadPoolExecutor(
        max_workers=_tp_workers, thread_name_prefix="scan"
    )

    _pending_scans: deque = deque()   # use deque — O(1) popleft vs O(n) list pop

    def _process_async(lines: list[str]) -> None:
        """Submit lines to thread pool. Non-blocking — never stalls the event loop.
        Backpressure is handled by the semaphore on _download_part and the
        bounded write queues. We track pending futures only to drain them cleanly
        at the end — we do NOT block here waiting for them."""
        fut = _thread_pool.submit(_process_chunk_lines, lines)
        _pending_scans.append(fut)
        # Cheap O(1) drain of already-finished futures to keep the deque small
        while _pending_scans and _pending_scans[0].done():
            _pending_scans.popleft()

    async def _drain_scans() -> None:
        """Wait for all pending scan futures to complete.
        Uses asyncio.wrap_future so we yield the event loop while waiting —
        no blocking, no deadlock risk."""
        if not _pending_scans:
            return
        futs = list(_pending_scans)
        _pending_scans.clear()
        if futs:
            # wrap_future bridges concurrent.futures → asyncio properly
            await asyncio.gather(
                *[asyncio.wrap_future(f) for f in futs],
                return_exceptions=True,
            )

    def _split_chunk(leftover: bytearray, raw_chunk: bytes) -> tuple[list[str], bytearray]:
        """Split on newline boundary with minimal copying.
        Extends leftover in-place, finds last newline, returns lines + new tail.
        The tail is a new bytearray (usually tiny — a partial line < 1 KB)."""
        leftover += raw_chunk          # bytearray += bytes — no intermediate copy
        last_nl = leftover.rfind(b"\n")
        if last_nl == -1:
            return [], leftover        # no complete line yet — keep accumulating
        # Slice only the tail (usually a few bytes — a partial last line)
        new_leftover = bytearray(leftover[last_nl + 1:])
        # Use memoryview for the decode — avoids copying the complete portion
        text  = memoryview(leftover)[:last_nl + 1].tobytes().decode("utf-8", errors="replace")
        del leftover[:]                # clear in-place — reuse the bytearray object
        lines = text.split("\n")
        if lines and lines[-1] == "":
            lines = lines[:-1]
        return lines, new_leftover

    # ── Memory pause gate — defined here so _download_part/_seek_stream can see it ──
    # The watchdog task sets/clears this. Downloads await it when RAM is critical.
    _mem_pause = asyncio.Event()
    _mem_pause.set()  # start un-paused

    # ── PATH A: Range-split parallel download — CDN ULTRA ────────────
    # Semaphore released BEFORE streaming begins.
    # All 64 parts stream simultaneously — 100+ MB/s on CDN.
    async def _download_part(part_id: int, start: int, end: int,
                             sem: asyncio.Semaphore) -> None:
        range_size   = end - start + 1
        part_headers = {**base_headers, "Range": f"bytes={start}-{end}"}
        timeout = aiohttp.ClientTimeout(total=None,
                                        connect=conn_timeout,
                                        sock_read=read_timeout)

        for attempt in range(1, max_retries + 1):
            if job.stopped:
                return
            try:
                # Semaphore gates CONNECTION SETUP only — released before streaming begins.
                # This is the correct pattern: limit how many new connections open at once
                # but allow all open streams to read data fully concurrently.
                async with sem:
                    resp = await session.get(
                        url, headers=part_headers,
                        timeout=timeout, ssl=False,
                        allow_redirects=True,
                        raise_for_status=False,
                    )

                # ⚡ Semaphore RELEASED — stream at full concurrency outside the lock
                if resp.status not in (200, 206):
                    await resp.release()
                    log.warning(f"[Link {idx}] Part {part_id}: "
                                f"HTTP {resp.status} (attempt {attempt})")
                    if attempt < max_retries:
                        await asyncio.sleep(calculate_backoff(attempt))
                    continue

                # If server ignores our range and returns full 200,
                # only part 0 should process it (others bail out silently).
                if resp.status == 200 and range_forced and part_id != 0:
                    await resp.release()
                    return
                try:
                    leftover      = bytearray()
                    range_written = 0
                    cap = range_size if resp.status == 206 else (file_size or 2**62)

                    async for raw_chunk in resp.content.iter_chunked(chunk_size):
                        if job.stopped:
                            return
                        # Memory watchdog backpressure — wait if RAM > 800 MB
                        if not _mem_pause.is_set():
                            await _mem_pause.wait()
                        remaining = cap - range_written
                        if len(raw_chunk) > remaining:
                            raw_chunk = raw_chunk[:remaining]
                        if not raw_chunk:
                            break

                        clen = len(raw_chunk)
                        range_written        += clen
                        bytes_done[0]        += clen
                        job.total_bytes_done += clen

                        lines, leftover = _split_chunk(leftover, raw_chunk)
                        if lines:
                            _process_async(lines)

                        if range_written >= cap:
                            break
                        # Yield to event loop every chunk — ensures all 32/64 parts
                        # get fair scheduling and prevents one fast part starving others
                        await asyncio.sleep(0)

                    if leftover:
                        tail = leftover.decode("utf-8", errors="replace").split("\n")
                        if tail:
                            _process_async(tail)
                finally:
                    await resp.release()
                return

            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.warning(f"[Link {idx}] Part {part_id} attempt {attempt}: "
                             f"{type(e).__name__}: {e}")
                if attempt < max_retries:
                    await asyncio.sleep(calculate_backoff(attempt))

        log.error(f"[Link {idx}] Part {part_id} FAILED after {max_retries} attempts — skipping")

    # ── PATH B: Seek-split parallel fallback ────────────────────────
    # Server does NOT support byte ranges. Strategy:
    #   - Split the file into N_SPLIT logical segments by byte offset
    #   - Open N_STREAMS connections simultaneously
    #   - Each stream fast-discards bytes until it reaches its segment start,
    #     then scans until segment end, then closes the connection.
    # Result: full parallel coverage of the file with zero duplicate scanning.
    # Each stream only reads 1/N_SPLIT of the file's data into Python — fast.
    # FREE: 50 segs / 32 streams  VIP: 32/32  GOD: 50 segs / 32 streams
    N_SPLIT   = (50 if job.god else 32 if job.vip else 50)  # logical segments
    N_STREAMS = (32 if job.god else 32 if job.vip else 32)   # parallel connections
    # Each stream handles ceil(N_SPLIT / N_STREAMS) segments in sequence.

    async def _seek_stream(stream_id: int, seg_start: int, seg_end: int,
                           is_first: bool) -> None:
        """
        Open one HTTP connection, skip to seg_start, scan through seg_end.
        seg_start / seg_end are byte offsets into the file.
        is_first: this stream also captures Content-Length for progress.
        """
        timeout = aiohttp.ClientTimeout(total=None,
                                        connect=conn_timeout,
                                        sock_read=read_timeout)
        for attempt in range(1, max_retries + 1):
            if job.stopped:
                return
            try:
                async with session.get(url, headers=base_headers,
                                       timeout=timeout, ssl=False,
                                       allow_redirects=True) as resp:
                    if is_first:
                        cl = int(resp.headers.get("Content-Length", 0))
                        if cl and not job.total_bytes_expected:
                            job.total_bytes_expected += cl

                    pos      = 0
                    leftover = bytearray()
                    scan_len = seg_end - seg_start  # bytes we actually scan
                    scanned  = 0

                    async for raw_chunk in resp.content.iter_chunked(chunk_size):
                        if job.stopped:
                            return
                        # Memory watchdog backpressure
                        if not _mem_pause.is_set():
                            await _mem_pause.wait()

                        chunk_start = pos
                        chunk_end   = pos + len(raw_chunk)
                        pos         = chunk_end

                        # ── Fast-discard phase: before our segment ───────
                        if chunk_end <= seg_start:
                            continue

                        # ── Trim to our segment window ───────────────────
                        slice_start = max(seg_start - chunk_start, 0)
                        slice_end   = min(seg_end   - chunk_start, len(raw_chunk))
                        if slice_end <= slice_start:
                            if pos >= seg_end:
                                break
                            continue

                        piece = raw_chunk[slice_start:slice_end]
                        plen  = len(piece)
                        scanned              += plen
                        bytes_done[0]        += plen
                        job.total_bytes_done += plen

                        lines, leftover = _split_chunk(leftover, piece)
                        if lines:
                            _process_async(lines)

                        if pos >= seg_end:
                            break
                        await asyncio.sleep(0)  # yield — fair scheduling

                    if leftover:
                        tail = leftover.decode("utf-8", errors="replace").split("\n")
                        if tail:
                            _process_async(tail)
                    return

            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.warning(f"[Link {idx}] SeekStream {stream_id} attempt {attempt}: "
                             f"{type(e).__name__}: {e}")
                if attempt < max_retries:
                    await asyncio.sleep(calculate_backoff(attempt))

        log.error(f"[Link {idx}] SeekStream {stream_id} FAILED after {max_retries} attempts")

    async def _download_stream_fallback() -> None:
        if not file_size:
            # Unknown file size — can't split. Use single stream.
            log.info(f"[Link {idx}] Unknown size — single stream fallback")
            timeout = aiohttp.ClientTimeout(total=None, connect=conn_timeout, sock_read=read_timeout)
            for attempt in range(1, max_retries + 1):
                if job.stopped:
                    return
                try:
                    async with session.get(url, headers=base_headers, timeout=timeout,
                                           ssl=False, allow_redirects=True) as resp:
                        cl = int(resp.headers.get("Content-Length", 0))
                        if cl:
                            job.total_bytes_expected += cl
                        leftover = bytearray()
                        async for raw_chunk in resp.content.iter_chunked(chunk_size):
                            if job.stopped:
                                return
                            clen = len(raw_chunk)
                            bytes_done[0]        += clen
                            job.total_bytes_done += clen
                            lines, leftover = _split_chunk(leftover, raw_chunk)
                            if lines:
                                _process_async(lines)
                        if leftover:
                            tail = leftover.decode("utf-8", errors="replace").split("\n")
                            if tail:
                                _process_async(tail)
                        return
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    log.warning(f"[Link {idx}] Single stream attempt {attempt}: {e}")
                    if attempt < max_retries:
                        await asyncio.sleep(calculate_backoff(attempt))
            return

        # File size known — divide into N_SPLIT segments, assign to N_STREAMS workers
        seg_size = max(file_size // N_SPLIT, 1)
        segments = []
        for i in range(N_SPLIT):
            s = i * seg_size
            e = s + seg_size if i < N_SPLIT - 1 else file_size
            segments.append((s, e))

        # Assign segments round-robin to streams
        stream_segs: list[list] = [[] for _ in range(N_STREAMS)]
        for i, seg in enumerate(segments):
            stream_segs[i % N_STREAMS].append(seg)

        log.info(f"[Link {idx}] Seek-split: {N_SPLIT} segs / {N_STREAMS} streams, "
                 f"file={file_size/1_048_576:.1f}MB")

        async def _run_stream(stream_id: int):
            segs = stream_segs[stream_id]
            for j, (s, e) in enumerate(segs):
                if job.stopped:
                    return
                await _seek_stream(stream_id, s, e, is_first=(stream_id == 0 and j == 0))

        await asyncio.gather(*[_run_stream(i) for i in range(N_STREAMS)])

    # ── Run ──────────────────────────────────────────────────────────
    writer_task   = asyncio.create_task(_writer())
    reporter_task = asyncio.create_task(_progress_reporter())

    # ── Memory watchdog — Railway 1 GB plan safety net ───────────────
    # If RSS exceeds 800 MB, pause all new chunk processing briefly to let
    # the writer flush and GC reclaim memory. Prevents OOM on 3 GB+ files.

    async def _memory_watchdog():
        try:
            import psutil, os
            proc = psutil.Process(os.getpid())
            while not reporter_stop.is_set():
                await asyncio.sleep(5)
                rss_mb = proc.memory_info().rss / 1_048_576
                # Codespaces 16GB: pause only when clearly in danger (>12 GB).
                # Railway 1GB threshold (900MB) was causing false pauses here — removed.
                if rss_mb > 12_000:
                    if _mem_pause.is_set():
                        log.warning(f"[Link {idx}] RAM {rss_mb:.0f} MB > 12 GB — pausing downloads")
                        _mem_pause.clear()
                elif rss_mb < 10_000:
                    if not _mem_pause.is_set():
                        log.info(f"[Link {idx}] RAM {rss_mb:.0f} MB — resuming downloads")
                        _mem_pause.set()
        except ImportError:
            pass  # psutil not available — skip watchdog gracefully

    watchdog_task = asyncio.create_task(_memory_watchdog())
    try:
        if range_supported:
            part_size = max(file_size // n_parts, 1)
            parts = []
            for i in range(n_parts):
                s = i * part_size
                e = (s + part_size - 1) if i < n_parts - 1 else (file_size - 1)
                parts.append((i, s, e))

            sem = asyncio.Semaphore(max_workers)
            await asyncio.gather(*[_download_part(pid, s, e, sem)
                                   for pid, s, e in parts])
        else:
            await _download_stream_fallback()

        await _drain_scans()
        for wq in write_queues.values():
            await wq.put(BUF_SENTINEL)
        await writer_task

        _db["stats"]["total_bytes_downloaded"] = (
            _db["stats"].get("total_bytes_downloaded", 0) + bytes_done[0]
        )
        await _asave()

        await _update_card(
            job, 100, 0.0, "✅ Done",
            job.total_bytes_done / 1_048_576,
            job.total_bytes_expected / 1_048_576,
            f"Link {idx} complete ✅",
            force=True,
        )
        log.info(f"[Link {idx}] Done — {sum(hits.values())} hits, "
                 f"{bytes_done[0]/1_048_576:.1f} MB")
        return hits, result_paths

    except asyncio.CancelledError:
        await _drain_scans()
        for wq in write_queues.values():
            await wq.put(BUF_SENTINEL)
        try:
            await writer_task
        except Exception:
            pass
        raise
    except Exception as e:
        log.error(f"[Link {idx}] Fatal error: {e}\n{traceback.format_exc()}")
        await _drain_scans()
        for wq in write_queues.values():
            await wq.put(BUF_SENTINEL)
        try:
            await writer_task
        except Exception:
            pass
        await _update_card(
            job, 0, 0.0, "—",
            job.total_bytes_done / 1_048_576,
            job.total_bytes_expected / 1_048_576,
            f"Link {idx}: error — {e}",
        )
        return hits, result_paths
    finally:
        reporter_stop.set()
        reporter_task.cancel()
        watchdog_task.cancel()
        try:
            await reporter_task
        except asyncio.CancelledError:
            pass
        try:
            await watchdog_task
        except asyncio.CancelledError:
            pass
        _thread_pool.shutdown(wait=False)

# ─────────────────────────────────────────────────────────────────────
#  Cleanup
# ─────────────────────────────────────────────────────────────────────
def _sync_cleanup(temp_files: list) -> int:
    removed = 0
    for p in temp_files:
        try:
            pp = Path(p)
            if pp.exists():
                pp.unlink()
                removed += 1
        except Exception as e:
            log.warning(f"Cleanup {p}: {e}")
    return removed

async def cleanup_job(job: Job):
    removed = await asyncio.get_event_loop().run_in_executor(
        None, _sync_cleanup, list(job.temp_files)
    )
    log.info(f"Cleanup done — {removed} files for uid={job.uid}")

# ─────────────────────────────────────────────────────────────────────
#  Batch splitter & sender
# ─────────────────────────────────────────────────────────────────────
BATCH_SIZE_BYTES = 45 * 1024 * 1024

async def split_and_send(bot, chat_id: int, result_path: Path,
                         keywords: list[str], idx: int, tier: str,
                         hits: dict, job: Job):
    total_hits = sum(hits.values())
    kw_str = ", ".join(keywords)
    tier_badge = "👑 VIP" if tier == "vip" else "🔰 FREE"
    file_size = result_path.stat().st_size if result_path.exists() else 0

    if file_size == 0:
        await safe_send(bot, chat_id,
            f"ℹ️ *Link {idx}:* No matches found.", parse_mode=ParseMode.MARKDOWN)
        return

    if file_size <= BATCH_SIZE_BYTES:
        cap = (
            f"📂 {tier_badge} RESULTS\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"🎯 Keywords: `{kw_str}`\n"
            f"💥 Total Hits: `{total_hits:,}`\n"
            f"📦 Batch: 1/1"
        )
        await safe_send_doc(bot, chat_id, result_path, caption=cap)
        return

    loop = asyncio.get_event_loop()

    def _sync_split() -> list[Path]:
        paths: list[Path] = []
        buf: list[str] = []
        buf_size = 0
        bi = 0
        with open(result_path, "r", encoding="utf-8", errors="replace") as fin:
            for line in fin:
                buf.append(line)
                buf_size += len(line.encode("utf-8"))
                if buf_size >= BATCH_SIZE_BYTES:
                    bi += 1
                    bp = result_path.with_suffix(f".batch{bi}.txt")
                    with open(bp, "w", encoding="utf-8") as fout:
                        fout.writelines(buf)
                    paths.append(bp)
                    buf.clear()
                    buf_size = 0
            if buf:
                bi += 1
                bp = result_path.with_suffix(f".batch{bi}.txt")
                with open(bp, "w", encoding="utf-8") as fout:
                    fout.writelines(buf)
                paths.append(bp)
        return paths

    batch_paths = await loop.run_in_executor(None, _sync_split)
    for bp in batch_paths:
        job.temp_files.append(bp)

    total_batches = len(batch_paths)
    send_sem = asyncio.Semaphore(3)

    async def _send_one(bi: int, bp: Path):
        cap = (
            f"📂 {tier_badge} RESULTS\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"🎯 Keywords: `{kw_str}`\n"
            f"💥 Total Hits: `{total_hits:,}`\n"
            f"📦 Batch: `{bi}/{total_batches}`"
        )
        async with send_sem:
            await safe_send_doc(bot, chat_id, bp, caption=cap)

    await asyncio.gather(*[_send_one(bi, bp) for bi, bp in enumerate(batch_paths, 1)])


async def merge_and_send(bot, chat_id: int, job: Job, tier: str):
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    tier_badge = "👑 VIP" if tier == "vip" else "🔰 FREE"

    for kw in job.keywords:
        safe_kw = re.sub(r'[^\w]', '', kw) or "results"
        merged_path = RESULTS_DIR / f"merged_{job.uid}_{safe_kw[:60]}_{ts}.txt"
        job.temp_files.append(merged_path)

        kw_hits = 0
        with open(merged_path, "w", encoding="utf-8") as fout:
            for i, info in sorted(job.results.items()):
                if info["status"] == "done":
                    rp_str = info.get("result_paths", {}).get(kw) or info.get("result_path")
                    if rp_str and Path(rp_str).exists():
                        kw_hits += info.get("hits", {}).get(kw, 0)
                        with open(rp_str, "r", encoding="utf-8", errors="replace") as fin:
                            for line in fin:
                                fout.write(line)

        file_size = merged_path.stat().st_size if merged_path.exists() else 0
        if file_size == 0:
            await safe_send(bot, chat_id,
                f"ℹ️ No matches found for keyword `{kw}` across all links.",
                parse_mode=ParseMode.MARKDOWN)
            continue

        cap = (
            f"📂 {tier_badge} MERGED RESULTS\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"🎯 Keyword: `{kw}`\n"
            f"💥 Total Hits: `{kw_hits:,}`\n"
            f"📦 All Links Combined"
        )
        if file_size <= BATCH_SIZE_BYTES:
            await safe_send_doc(bot, chat_id, merged_path, caption=cap)
        else:
            dummy_hits = {kw: kw_hits}
            await split_and_send(bot, chat_id, merged_path, [kw], 0, tier, dummy_hits, job)


async def process_link(session, url: str, idx: int, job: Job):
    if job.stopped:
        return

    hits, result_paths = await _process_link_streaming(session, url, idx, job)

    job.results[idx] = {
        "status": "done",
        "hits": hits,
        "result_paths": {kw: str(p) for kw, p in result_paths.items()} if isinstance(result_paths, dict) else {},
        "result_path": str(list(result_paths.values())[0]) if isinstance(result_paths, dict) and result_paths else None,
    }
    job.links_done += 1
    await _update_card(
        job, 100, 0.0, "—",
        job.total_bytes_done / 1_048_576,
        job.total_bytes_expected / 1_048_576,
        f"Link {idx} complete ✅ — {job.links_done}/{job.links_total} done",
        force=True,
    )


async def send_completed_results(job: Job):
    tier = "vip" if job.vip else "free"
    done_results = {i: info for i, info in job.results.items() if info["status"] == "done"}

    if not done_results:
        await safe_send(job.bot, job.chat_id,
            "ℹ️ No completed results to send.", parse_mode=ParseMode.MARKDOWN)
        return

    if job.single_file:
        await merge_and_send(job.bot, job.chat_id, job, tier)
    else:
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        tier_badge = "👑 VIP" if tier == "vip" else "🔰 FREE"
        for kw in job.keywords:
            safe_kw = re.sub(r'[^\w]', '', kw) or "results"
            merged_kw_path = RESULTS_DIR / f"kw_{safe_kw[:60]}_{job.uid}_{ts}.txt"
            job.temp_files.append(merged_kw_path)

            kw_hits = 0
            with open(merged_kw_path, "w", encoding="utf-8") as fout:
                for i, info in sorted(done_results.items()):
                    rp_str = info.get("result_paths", {}).get(kw) or info.get("result_path")
                    if rp_str and Path(rp_str).exists():
                        kw_hits += info.get("hits", {}).get(kw, 0)
                        with open(rp_str, "r", encoding="utf-8", errors="replace") as fin:
                            for line in fin:
                                fout.write(line)

            file_size = merged_kw_path.stat().st_size if merged_kw_path.exists() else 0
            if file_size == 0:
                await safe_send(job.bot, job.chat_id,
                    f"ℹ️ No matches found for keyword `{kw}`.",
                    parse_mode=ParseMode.MARKDOWN)
                continue

            cap = (
                f"📂 {tier_badge} RESULTS\n"
                f"━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
                f"🎯 Keyword: `{kw}`\n"
                f"💥 Total Hits: `{kw_hits:,}`\n"
                f"📦 All Links Combined"
            )
            if file_size <= BATCH_SIZE_BYTES:
                await safe_send_doc(job.bot, job.chat_id, merged_kw_path, caption=cap)
            else:
                dummy_hits = {kw: kw_hits}
                await split_and_send(job.bot, job.chat_id, merged_kw_path, [kw], 0, tier, dummy_hits, job)


async def run_job(job: Job):
    global _current_job
    _current_job = job
    _db["stats"]["total_scans"] += 1
    _db["stats"]["total_users"].add(job.uid)
    await _asave()

    _save_pending_job(job)

    total_links = len([u for u in job.links if u.strip()])
    job.links_total = total_links
    job.live_hits = {k: 0 for k in job.keywords}
    job._card_lock = asyncio.Lock()

    init_card = _build_stats_card(job, 0, 0.0, "—", 0.0, 0.0, "Starting…")
    card_msg = await safe_send(job.bot, job.chat_id, init_card, parse_mode=ParseMode.MARKDOWN)
    if card_msg:
        job.live_stats_mid = card_msg.message_id

    # ── Codespaces-Optimised TCP Connector ───────────────────────────
    # GOD: 64 parts + retry headroom. Codespaces has plenty of FDs and RAM.
    if job.god:
        connector = aiohttp.TCPConnector(
            limit=192,              # 64 parts + 128 headroom for retries/probes
            limit_per_host=128,     # all 64 + retries to same CDN host freely
            ttl_dns_cache=3600,
            force_close=False,
            enable_cleanup_closed=True,
            keepalive_timeout=300,  # keep connections warm — Codespaces stable network
        )
    elif job.vip:
        connector = aiohttp.TCPConnector(
            limit=96,
            limit_per_host=64,
            ttl_dns_cache=300,
            force_close=False,
            enable_cleanup_closed=True,
            keepalive_timeout=120,
        )
    else:
        connector = aiohttp.TCPConnector(
            limit=60,
            limit_per_host=50,
            ttl_dns_cache=300,
            force_close=False,
            enable_cleanup_closed=True,
            keepalive_timeout=60,
        )

    try:
        async with aiohttp.ClientSession(
            connector=connector,
            # read_bufsize: 4 MB for GOD (matches 2× chunk_size), 1 MB for others.
            # Codespaces has 16 GB — we can afford large kernel read buffers.
            read_bufsize=4 * 1024 * 1024 if job.god else 1 * 1024 * 1024,
        ) as session:
            valid_links = [(i + 1, url.strip()) for i, url in enumerate(job.links) if url.strip()]

            for link_num, (idx, url) in enumerate(valid_links, 1):
                if job.stopped:
                    break
                if idx in job.results and job.results[idx].get("status") == "done":
                    log.info(f"Resuming: skipping link {idx} (already done)")
                    continue
                if _db.get("locked", False):
                    await _update_card(job, 0, 0.0, "—",
                                       job.total_bytes_done / 1_048_576,
                                       job.total_bytes_expected / 1_048_576,
                                       "🔒 Bot locked by admin — scan stopped")
                    job.stopped = True
                    break
                if link_num > 1:
                    await _update_card(job, 0, 0.0, "—",
                                       job.total_bytes_done / 1_048_576,
                                       job.total_bytes_expected / 1_048_576,
                                       f"Starting link {idx} ({link_num}/{len(valid_links)})…")
                await process_link(session, url, idx, job)
                _save_pending_job(job)

        if job.stopped:
            done_count = sum(1 for i in job.results.values() if i["status"] == "done")
            await _update_card(job, 0, 0.0, "—",
                               job.total_bytes_done / 1_048_576,
                               job.total_bytes_expected / 1_048_576,
                               f"🛑 Stopped — {done_count}/{job.links_total} links done · sending results…")
            await send_completed_results(job)
            await safe_send(job.bot, job.chat_id,
                "✅ *Done. Results sent above.*\n\nSend /start to run another scan.",
                parse_mode=ParseMode.MARKDOWN)
        else:
            done_mb = job.total_bytes_done / 1_048_576
            exp_mb  = job.total_bytes_expected / 1_048_576
            await _update_card(job, 100, 0.0, "✅ Complete",
                               done_mb, exp_mb,
                               f"All {job.links_total} links done · sending results…")

            ts    = datetime.now().strftime("%Y%m%d_%H%M%S")
            spath = RESULTS_DIR / f"summary_{job.uid}_{ts}.txt"
            job.temp_files.append(spath)
            with open(spath, "w", encoding="utf-8") as f:
                f.write("ZY Combo Scanner — Scan Report\n")
                f.write(f"Date     : {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")
                f.write(f"Keywords : {', '.join(job.keywords)}\n")
                f.write(f"Total DL : {_fmt(done_mb)}\n")
                f.write(f"Tier     : {'GOD' if job.god else 'VIP' if job.vip else 'Free'}\n\n")
                for i, info in sorted(job.results.items()):
                    f.write(f"Link {i} — {info['status'].upper()}\n")
                    for kw, cnt in info.get("hits", {}).items():
                        f.write(f"  {kw}: {cnt:,} hits\n")
                    f.write("\n")

            await send_completed_results(job)
            await safe_send_doc(job.bot, job.chat_id, spath, caption="📋 Scan Summary")
            await safe_send(job.bot, job.chat_id,
                "✅ *All done! Results sent above.*\n\nSend /start to run another scan.",
                parse_mode=ParseMode.MARKDOWN)

    except asyncio.CancelledError:
        await _update_card(job, 0, 0.0, "—",
                           job.total_bytes_done / 1_048_576,
                           job.total_bytes_expected / 1_048_576,
                           "🛑 Scan cancelled — sending completed results…")
        await send_completed_results(job)
    except Exception as e:
        log.error(traceback.format_exc())
        await _update_card(job, 0, 0.0, "—",
                           job.total_bytes_done / 1_048_576,
                           job.total_bytes_expected / 1_048_576,
                           f"💥 Fatal error: {e}")
    finally:
        _clear_pending_job()
        await cleanup_job(job)
        _current_job = None
        _running_tasks.pop(job.uid, None)
        user_state[job.uid] = {"step": "idle", "links": [], "keywords": []}
        if not _job_queue.empty():
            try:
                nj = _queue_list[0] if _queue_list else None
                if nj:
                    await safe_send(nj.bot, nj.chat_id,
                        "🔔 *Queue moved — your scan is starting now!*",
                        parse_mode=ParseMode.MARKDOWN)
            except Exception:
                pass

# ─────────────────────────────────────────────────────────────────────
#  Queue worker
# ─────────────────────────────────────────────────────────────────────
async def _watchdog_queue_worker():
    while True:
        if _shutdown_event and _shutdown_event.is_set():
            log.info("queue_watchdog: shutdown — exiting.")
            return
        task = asyncio.create_task(queue_worker(), name="queue_worker")
        try:
            await task
            log.info("queue_worker exited cleanly.")
            return
        except asyncio.CancelledError:
            log.info("queue_watchdog cancelled.")
            task.cancel()
            return
        except Exception as e:
            log.error(f"queue_worker crashed: {e}\n{traceback.format_exc()}")
            log.warning("Restarting queue_worker in 3 seconds…")
            await asyncio.sleep(3)


async def queue_worker():
    while True:
        if _shutdown_event and _shutdown_event.is_set():
            return
        try:
            job = await _job_queue.get()
        except asyncio.CancelledError:
            return
        except Exception as e:
            if "Event loop is closed" in str(e):
                return
            log.error(f"queue_worker: error waiting for job: {e}")
            await asyncio.sleep(1)
            continue

        if job in _queue_list:
            _queue_list.remove(job)

        try:
            task = asyncio.create_task(run_job(job))
            _running_tasks[job.uid] = task
            job.cancel_task = task
            await task
        except asyncio.CancelledError:
            log.warning(f"run_job for uid={job.uid} cancelled.")
            _current_job = None
            _running_tasks.pop(job.uid, None)
            user_state[job.uid] = {"step": "idle", "links": [], "keywords": []}
            try:
                await safe_send(job.bot, job.chat_id,
                    "⚠️ *Scan was interrupted.* Use /start to try again.",
                    parse_mode=ParseMode.MARKDOWN)
            except Exception:
                pass
        except Exception as e:
            log.error(f"run_job unhandled error uid={job.uid}: {e}\n{traceback.format_exc()}")
            try:
                await safe_send(job.bot, job.chat_id,
                    f"💥 *Scan crashed unexpectedly.*\n\n`{e}`\n\nUse /start to try again.",
                    parse_mode=ParseMode.MARKDOWN)
            except Exception:
                pass
            _current_job = None
            _running_tasks.pop(job.uid, None)
            user_state[job.uid] = {"step": "idle", "links": [], "keywords": []}
        finally:
            _job_queue.task_done()

def _queue_pos(uid: int):
    for i, j in enumerate(_queue_list):
        if j.uid == uid:
            return i + 1
    return None

def _in_queue(uid: int) -> bool:
    return any(j.uid == uid for j in _queue_list)

# ─────────────────────────────────────────────────────────────────────
#  Keyboards
# ─────────────────────────────────────────────────────────────────────
def server_keyboard(uid: int) -> InlineKeyboardMarkup:
    buttons = []
    queue_len = len(_queue_list)
    if _db.get("free_enabled", True):
        buttons.append([InlineKeyboardButton(
            f"🟢 Free Server (Queue: {queue_len})",
            callback_data="server:free")])
    if is_vip(uid):
        buttons.append([InlineKeyboardButton(
            f"⭐ VIP Server 2 (Queue: {queue_len})",
            callback_data="server:vip")])
    if is_god(uid):
        buttons.append([InlineKeyboardButton(
            f"⚡ GOD MODE Server (Queue: {queue_len})",
            callback_data="server:god")])
    return InlineKeyboardMarkup(buttons)

def savemode_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("📄 Single file (merged)", callback_data="save:single")],
        [InlineKeyboardButton("📂 Separate files per link", callback_data="save:separate")],
    ])

# ─────────────────────────────────────────────────────────────────────
#  Commands
# ─────────────────────────────────────────────────────────────────────
async def cmd_start(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    _db["stats"]["total_users"].add(uid)
    await _asave()

    if _in_queue(uid):
        pos = _queue_pos(uid)
        await update.message.reply_text(
            f"⏳ You're queued at *#{pos}*. Use /cancel to leave.",
            parse_mode=ParseMode.MARKDOWN)
        return
    if _current_job and _current_job.uid == uid:
        await update.message.reply_text("⏳ Your scan is running. Use /stop to stop it.")
        return

    current_step = user_state[uid].get("step", "idle")
    if current_step not in ("idle",) and not _in_queue(uid):
        user_state[uid] = {"step": "idle", "links": [], "keywords": []}

    missing = await check_joined_channels(ctx.bot, uid)
    if missing:
        ch_lines = "\n".join(f"• `{c}`" for c in missing)
        keyboard = await build_channel_join_keyboard(missing)
        await update.message.reply_text(
            f"📢 *Join Required Channel(s)*\n\n"
            f"{ch_lines}\n\n"
            f"Join the channel(s) above, then click *Check Membership*.",
            parse_mode=ParseMode.MARKDOWN,
            reply_markup=keyboard)
        return

    user_state[uid] = {"step": "awaiting_links", "links": [], "keywords": []}
    await update.message.reply_text(
        "📎 Send your download link(s) (comma-separated):\n\n"
        "Example: `https://cdn1.example.xyz/file1.txt`",
        parse_mode=ParseMode.MARKDOWN)

async def cmd_stop(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    if _current_job and _current_job.uid == uid:
        _current_job.stopped = True
        await update.message.reply_text(
            "🛑 *Stop requested!*\n\n"
            "Current link will finish processing, then results will be sent.\n"
            "Please wait…",
            parse_mode=ParseMode.MARKDOWN)
        return
    if _in_queue(uid):
        for j in list(_queue_list):
            if j.uid == uid:
                _queue_list.remove(j)
        user_state[uid] = {"step": "idle", "links": [], "keywords": []}
        await update.message.reply_text("🛑 Removed from queue.")
        return
    await update.message.reply_text("Nothing is running. Send /start to begin.")

async def cmd_cancel(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    if _in_queue(uid):
        for j in list(_queue_list):
            if j.uid == uid:
                _queue_list.remove(j)
        user_state[uid] = {"step": "idle", "links": [], "keywords": []}
        await update.message.reply_text("🛑 Removed from queue. Send /start to try again.")
        return
    if _current_job and _current_job.uid == uid:
        user_state[uid] = {"step": "idle", "links": [], "keywords": []}
        await update.message.reply_text("🛑 Use /stop to receive completed results.")
        return
    await update.message.reply_text("Nothing to cancel. Send /start to begin.")

async def cmd_queue(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    lines = ["📋 *Queue Status*\n"]
    if _current_job:
        you = " ← *you*" if _current_job.uid == uid else ""
        lines.append(f"▶️ Running: `{_current_job.uid}`{you}")
    else:
        lines.append("✅ Nothing running.")
    if _queue_list:
        lines.append(f"\n⏳ Waiting ({len(_queue_list)}):")
        for i, j in enumerate(_queue_list):
            you = " ← *you*" if j.uid == uid else ""
            lines.append(f"  {i+1}. `{j.uid}`{you}")
    else:
        lines.append("📭 Queue empty.")
    await update.message.reply_text("\n".join(lines), parse_mode=ParseMode.MARKDOWN)

async def cmd_vipinfo(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    entry = _db["vip"].get(str(uid))
    if not entry or not is_vip(uid):
        await update.message.reply_text(
            "❌ You don't have VIP access.\n\nContact admin to upgrade! 👑")
        return
    if entry.get("permanent"):
        label = "♾ Permanent"
    else:
        exp = datetime.fromisoformat(entry["expires"])
        label = f"⏰ Expires: {exp.strftime('%Y-%m-%d %H:%M')} UTC"
    link_limit = _db.get("link_limit")
    lbl = f"Up to {link_limit} links" if link_limit else "Unlimited links"
    await update.message.reply_text(
        f"👑 *VIP Status*\n\n"
        f"✅ Active\n{label}\n\n"
        f"Perks:\n"
        f"• {lbl}\n"
        f"• {N_PARTS_VIP} parallel download parts ({MAX_WORKERS_VIP} active at once)\n"
        f"• 1 MB chunks — fast streaming\n"
        f"• Real-time streaming scan — no intermediate files\n"
        f"• No size cap",
        parse_mode=ParseMode.MARKDOWN)

def _admin_only(func):
    async def wrapper(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
        if not is_admin(update.effective_user.id):
            await update.message.reply_text("🚫 Admin only.")
            return
        await func(update, ctx)
    return wrapper

@_admin_only
async def cmd_stats(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    s = _db["stats"]
    vip_count = sum(1 for uid in _db["vip"] if is_vip(int(uid)))
    free_st = "✅ ON" if _db.get("free_enabled", True) else "🔴 OFF"
    lock_st = "🔒 LOCKED" if _db.get("locked", False) else "🔓 Unlocked"
    channels = _db.get("required_channels", [])
    channels_str = "\n    • ".join(channels) if channels else "None"
    link_limit = _db.get("link_limit") or "Unlimited"
    free_limit = _db.get("free_size_limit_mb", 500)
    total_gb = _fmt_gb_total()

    await update.message.reply_text(
        f"📊 *Bot Statistics*\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━\n\n"
        f"👥 Total users: `{len(s['total_users'])}`\n"
        f"🔍 Total scans: `{s['total_scans']}`\n"
        f"📥 Total downloaded: `{total_gb}`\n"
        f"👑 Active VIPs: `{vip_count}`\n\n"
        f"🔰 Free server: {free_st}\n"
        f"📏 Free size limit: `{free_limit} MB`\n"
        f"🔗 VIP link limit: `{link_limit}`\n\n"
        f"📢 Required channels:\n    • {channels_str}\n\n"
        f"🔒 Lock state: {lock_st}\n"
        f"⏳ Queue length: `{len(_queue_list)}`\n"
        f"▶️ Running: `{'Yes' if _current_job else 'No'}`",
        parse_mode=ParseMode.MARKDOWN)

@_admin_only
async def cmd_broadcast(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    msg = " ".join(ctx.args)
    if not msg:
        await update.message.reply_text("Usage: /broadcast <message>")
        return
    sent = 0
    for uid in list(_db["stats"]["total_users"]):
        try:
            await ctx.bot.send_message(chat_id=uid,
                text=f"📢 *Announcement*\n\n{msg}", parse_mode=ParseMode.MARKDOWN)
            sent += 1
            await asyncio.sleep(0.05)
        except Exception:
            pass
    await update.message.reply_text(f"✅ Broadcast sent to {sent} user(s).")

@_admin_only
async def cmd_addvip(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not ctx.args:
        await update.message.reply_text("Usage: /addvip <uid> [days]")
        return
    try:
        target = int(ctx.args[0])
    except ValueError:
        await update.message.reply_text("❌ Invalid user ID.")
        return
    days = int(ctx.args[1]) if len(ctx.args) > 1 else None
    if days:
        exp = (datetime.utcnow() + timedelta(days=days)).isoformat()
        _db["vip"][str(target)] = {"expires": exp, "permanent": False}
        label = f"{days} day(s)"
    else:
        _db["vip"][str(target)] = {"permanent": True}
        label = "permanent"
    await _asave()
    await update.message.reply_text(
        f"✅ VIP granted to `{target}` — {label}.", parse_mode=ParseMode.MARKDOWN)
    try:
        await ctx.bot.send_message(chat_id=target,
            text=f"🎉 *You've been upgraded to VIP!*\n\nDuration: {label}\n\nEnjoy unlimited scanning! 👑",
            parse_mode=ParseMode.MARKDOWN)
    except Exception:
        pass

@_admin_only
async def cmd_rmvip(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not ctx.args:
        await update.message.reply_text("Usage: /rmvip <uid>")
        return
    uid = ctx.args[0]
    if uid in _db["vip"]:
        del _db["vip"][uid]
        await _asave()
        await update.message.reply_text(
            f"✅ VIP removed from `{uid}`.", parse_mode=ParseMode.MARKDOWN)
    else:
        await update.message.reply_text(
            f"❌ User `{uid}` is not VIP.", parse_mode=ParseMode.MARKDOWN)

@_admin_only
async def cmd_viptrial(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if len(ctx.args) < 2:
        await update.message.reply_text("Usage: /viptrial <uid> <hours>")
        return
    try:
        target = int(ctx.args[0])
        hours  = int(ctx.args[1])
    except ValueError:
        await update.message.reply_text("❌ Invalid arguments.")
        return
    exp = (datetime.utcnow() + timedelta(hours=hours)).isoformat()
    _db["vip"][str(target)] = {"expires": exp, "permanent": False}
    await _asave()
    await update.message.reply_text(
        f"✅ VIP trial ({hours}h) granted to `{target}`.", parse_mode=ParseMode.MARKDOWN)
    try:
        await ctx.bot.send_message(chat_id=target,
            text=f"🎉 *VIP Trial activated!*\n\n⏰ Duration: {hours} hour(s)\n\nEnjoy! 👑",
            parse_mode=ParseMode.MARKDOWN)
    except Exception:
        pass

@_admin_only
async def cmd_subscribers(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    vips = [(uid, entry) for uid, entry in _db["vip"].items() if is_vip(int(uid))]
    if not vips:
        await update.message.reply_text("No active VIP users.")
        return
    lines = ["👑 *Active VIP Users*\n"]
    for uid, entry in vips:
        if entry.get("permanent"):
            label = "♾ Permanent"
        else:
            exp = datetime.fromisoformat(entry["expires"])
            label = f"expires {exp.strftime('%Y-%m-%d')}"
        lines.append(f"• `{uid}` — {label}")
    await update.message.reply_text("\n".join(lines), parse_mode=ParseMode.MARKDOWN)

@_admin_only
async def cmd_addfreeserver(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    _db["free_enabled"] = True
    await _asave()
    await update.message.reply_text("✅ Free server is now *ON*.", parse_mode=ParseMode.MARKDOWN)

@_admin_only
async def cmd_rmfreeserver(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    _db["free_enabled"] = False
    await _asave()
    await update.message.reply_text("🔴 Free server is now *OFF*.", parse_mode=ParseMode.MARKDOWN)

@_admin_only
async def cmd_addrequiredchannel(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not ctx.args:
        await update.message.reply_text("Usage: /addrequiredchannel @channelname")
        return
    ch = ctx.args[0]
    if ch not in _db["required_channels"]:
        _db["required_channels"].append(ch)
        await _asave()
    channels_list = ", ".join(f"`{c}`" for c in _db["required_channels"])
    await update.message.reply_text(
        f"✅ Required channel added: `{ch}`\n\n📋 Current:\n{channels_list}",
        parse_mode=ParseMode.MARKDOWN)

@_admin_only
async def cmd_rmrequiredchannel(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not ctx.args:
        await update.message.reply_text("Usage: /rmrequiredchannel @channelname")
        return
    ch = ctx.args[0]
    if ch in _db["required_channels"]:
        _db["required_channels"].remove(ch)
        await _asave()
        channels_list = ", ".join(f"`{c}`" for c in _db["required_channels"]) if _db["required_channels"] else "None"
        await update.message.reply_text(
            f"✅ Removed: `{ch}`\n\n📋 Remaining:\n{channels_list}",
            parse_mode=ParseMode.MARKDOWN)
    else:
        await update.message.reply_text(f"❌ Not found: `{ch}`", parse_mode=ParseMode.MARKDOWN)

@_admin_only
async def cmd_lockall(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    _db["locked"] = True
    await _asave()
    if _current_job:
        _current_job.stopped = True
        await safe_send(ctx.bot, _current_job.chat_id,
            "🔒 *Bot locked by admin.* Your scan has been stopped.",
            parse_mode=ParseMode.MARKDOWN)
    for j in list(_queue_list):
        _queue_list.remove(j)
        user_state[j.uid] = {"step": "idle", "links": [], "keywords": []}
        try:
            await safe_send(ctx.bot, j.chat_id,
                "🔒 *Bot locked by admin.* You've been removed from the queue.",
                parse_mode=ParseMode.MARKDOWN)
        except Exception:
            pass
    await update.message.reply_text(
        "🔒 *Bot locked!*\n\nAll running scans stopped. Queue cleared.",
        parse_mode=ParseMode.MARKDOWN)

@_admin_only
async def cmd_unlockall(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    _db["locked"] = False
    await _asave()
    await update.message.reply_text(
        "🔓 *Bot unlocked!*\n\nUsers can now start new scans.",
        parse_mode=ParseMode.MARKDOWN)

@_admin_only
async def cmd_setlinklimit(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not ctx.args:
        current = _db.get("link_limit") or "Unlimited"
        await update.message.reply_text(
            f"📏 *Current VIP link limit:* `{current}`\n\nUsage: `/setlinklimit <number>` (0 = unlimited)",
            parse_mode=ParseMode.MARKDOWN)
        return
    try:
        n = int(ctx.args[0])
    except ValueError:
        await update.message.reply_text("❌ Usage: /setlinklimit <number>")
        return
    if n <= 0:
        _db["link_limit"] = None
        await _asave()
        await update.message.reply_text("✅ VIP link limit removed — *Unlimited*.", parse_mode=ParseMode.MARKDOWN)
    else:
        _db["link_limit"] = n
        await _asave()
        await update.message.reply_text(f"✅ VIP link limit set to *{n} links*.", parse_mode=ParseMode.MARKDOWN)

@_admin_only
async def cmd_setfreeserverlimit(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not ctx.args:
        current = _db.get("free_size_limit_mb", 500)
        await update.message.reply_text(
            f"📏 *Current free server limit:* `{current} MB`\n\nUsage: `/setfreeserverlimit 2GB` or `/setfreeserverlimit 500MB`",
            parse_mode=ParseMode.MARKDOWN)
        return
    raw = ctx.args[0].upper().strip()
    try:
        if raw.endswith("GB"):
            mb = float(raw[:-2]) * 1024
        elif raw.endswith("MB"):
            mb = float(raw[:-2])
        else:
            mb = float(raw)
    except ValueError:
        await update.message.reply_text("❌ Invalid format. Examples: `2GB`, `500MB`, `1024`")
        return
    _db["free_size_limit_mb"] = mb
    await _asave()
    label = f"{mb/1024:.1f} GB" if mb >= 1024 else f"{mb:.0f} MB"
    await update.message.reply_text(f"✅ Free server size limit set to *{label}*.", parse_mode=ParseMode.MARKDOWN)

@_admin_only
async def cmd_genkey(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not ctx.args:
        await update.message.reply_text(
            "❌ Usage: `/genkey <duration> [maxuser]`\n\nExamples: `30d` `12h` `45m` `permanent`",
            parse_mode=ParseMode.MARKDOWN)
        return
    duration_raw = ctx.args[0].lower().strip()
    max_users = 1
    if len(ctx.args) > 1:
        try:
            max_users = max(1, int(ctx.args[1]))
        except ValueError:
            await update.message.reply_text("❌ maxuser must be a number.")
            return
    seconds_total = None
    label = ""
    if duration_raw in ("permanent", "perm", "∞"):
        label = "Permanent"
    elif duration_raw.endswith("d"):
        try:
            days = int(duration_raw[:-1])
            seconds_total = days * 86400
            label = f"{days} day(s)"
        except ValueError:
            await update.message.reply_text("❌ Invalid duration.")
            return
    elif duration_raw.endswith("h"):
        try:
            hours = int(duration_raw[:-1])
            seconds_total = hours * 3600
            label = f"{hours} hour(s)"
        except ValueError:
            await update.message.reply_text("❌ Invalid duration.")
            return
    elif duration_raw.endswith("m"):
        try:
            minutes = int(duration_raw[:-1])
            seconds_total = minutes * 60
            label = f"{minutes} minute(s)"
        except ValueError:
            await update.message.reply_text("❌ Invalid duration.")
            return
    else:
        await update.message.reply_text("❌ Invalid duration. Use: `30d` `12h` `45m` `permanent`")
        return

    if "vip_keys" not in _db:
        _db["vip_keys"] = {}
    chars = string.ascii_uppercase + string.digits
    raw_k = "".join(secrets.choice(chars) for _ in range(12))
    key = f"ZY-{raw_k[:4]}-{raw_k[4:8]}-{raw_k[8:12]}"
    _db["vip_keys"][key] = {
        "seconds": seconds_total,
        "permanent": seconds_total is None,
        "max_users": max_users,
        "used_count": 0,
        "used_by": [],
        "created": datetime.utcnow().isoformat(),
    }
    await _asave()
    max_lbl = f"{max_users} user(s)" if max_users > 1 else "1 user (one-time)"
    await update.message.reply_text(
        f"🔑 *VIP Key Generated!*\n\n`{key}`\n\n"
        f"⏰ Duration: *{label}*\n"
        f"👥 Max redeems: *{max_lbl}*\n\n"
        f"Redeem with:\n`/redeem {key}`",
        parse_mode=ParseMode.MARKDOWN)


async def cmd_redeem(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    if not ctx.args:
        await update.message.reply_text(
            "❌ Usage: `/redeem <KEY>`\n\nExample: `/redeem ZY-AB12-CD34-EF56`",
            parse_mode=ParseMode.MARKDOWN)
        return
    key = ctx.args[0].upper().strip()
    keys = _db.get("vip_keys", {})
    if key not in keys:
        await update.message.reply_text("❌ Invalid key. Check it and try again.")
        return
    entry = keys[key]
    max_users  = entry.get("max_users", 1)
    used_count = entry.get("used_count", 0)
    used_by    = entry.get("used_by", [])
    if used_count >= max_users:
        await update.message.reply_text("❌ This key has reached its maximum redemptions.")
        return
    if uid in used_by:
        await update.message.reply_text("❌ You have already redeemed this key.")
        return
    seconds   = entry.get("seconds")
    permanent = entry.get("permanent", False)
    if permanent or seconds is None:
        _db["vip"][str(uid)] = {"permanent": True}
        label = "Permanent"
    else:
        exp = (datetime.utcnow() + timedelta(seconds=seconds)).isoformat()
        _db["vip"][str(uid)] = {"expires": exp, "permanent": False}
        if seconds >= 86400:
            label = f"{seconds // 86400} day(s)"
        elif seconds >= 3600:
            label = f"{seconds // 3600} hour(s)"
        else:
            label = f"{seconds // 60} minute(s)"
    entry["used_count"] = used_count + 1
    entry["used_by"]    = used_by + [uid]
    entry[f"used_at_{uid}"] = datetime.utcnow().isoformat()
    if max_users == 1:
        entry["used"] = True
        entry["used_by_legacy"] = uid
    await _asave()
    await update.message.reply_text(
        f"🎉 *VIP Activated!*\n\n✅ Key accepted\n⏰ Duration: *{label}*\n\n"
        f"You now have:\n"
        f"• Unlimited links\n"
        f"• {N_PARTS_VIP} download parts, {MAX_WORKERS_VIP} active at once\n"
        f"• Real-time streaming scan\n"
        f"• No size cap 👑",
        parse_mode=ParseMode.MARKDOWN)


@_admin_only
async def cmd_listkeys(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    keys = _db.get("vip_keys", {})
    active = [(k, v) for k, v in keys.items()
              if v.get("used_count", 0) < v.get("max_users", 1)]
    if not active:
        await update.message.reply_text("📭 No active (redeemable) VIP keys.")
        return
    lines = [f"🔑 *Active VIP Keys* ({len(active)})\n"]
    for k, v in active:
        seconds   = v.get("seconds")
        permanent = v.get("permanent", False)
        if permanent or seconds is None:
            dur = "♾ Permanent"
        elif seconds >= 86400:
            dur = f"{seconds // 86400}d"
        elif seconds >= 3600:
            dur = f"{seconds // 3600}h"
        else:
            dur = f"{seconds // 60}m"
        used = v.get("used_count", 0)
        maxu = v.get("max_users", 1)
        lines.append(f"• `{k}` — {dur} | {used}/{maxu} used")
    await update.message.reply_text("\n".join(lines), parse_mode=ParseMode.MARKDOWN)


@_admin_only
async def cmd_rmkey(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not ctx.args:
        await update.message.reply_text(
            "Usage: `/rmkey <KEY>` or `/rmkey all` or `/rmkey <userid>`",
            parse_mode=ParseMode.MARKDOWN)
        return
    arg  = ctx.args[0]
    keys = _db.get("vip_keys", {})
    if arg.lower() == "all":
        count = len(keys)
        _db["vip_keys"] = {}
        await _asave()
        await update.message.reply_text(f"🗑 Deleted *{count}* VIP key(s).", parse_mode=ParseMode.MARKDOWN)
        return
    key = arg.upper()
    if key in keys:
        del _db["vip_keys"][key]
        await _asave()
        await update.message.reply_text(f"🗑 Deleted key: `{key}`", parse_mode=ParseMode.MARKDOWN)
        return
    found = [k for k, v in list(keys.items()) if arg in v.get("used_by", [])]
    if found:
        for k in found:
            del _db["vip_keys"][k]
        await _asave()
        await update.message.reply_text(
            f"🗑 Deleted {len(found)} key(s) used by `{arg}`.", parse_mode=ParseMode.MARKDOWN)
        return
    await update.message.reply_text(f"❌ Key/user not found: `{arg}`", parse_mode=ParseMode.MARKDOWN)


# ─────────────────────────────────────────────────────────────────────
#  Message handler
# ─────────────────────────────────────────────────────────────────────
async def handle_message(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    uid  = update.effective_user.id
    text = update.message.text.strip()
    data = user_state[uid]
    step = data.get("step", "idle")

    if step == "idle":
        await update.message.reply_text("Send /start to begin.")
        return

    if step == "awaiting_links":
        parts = re.split(r'[,\n]+', text)
        links = []
        seen_links: set[str] = set()
        for part in parts:
            part = part.strip()
            for url in URL_RE.findall(part):
                url = url.rstrip('.,;)')
                if url and url not in seen_links:
                    seen_links.add(url)
                    links.append(url)
        if not links:
            await update.message.reply_text("⚠️ No valid links found. Please send URL(s).")
            return
        data["links"] = links
        data["step"]  = "awaiting_keywords"
        await update.message.reply_text(
            "🔗 *Link saved!*\n\n"
            "Enter Target Sites or Keywords (comma-separated).\n"
            "Example: `crunchyroll.com, netflix.com`",
            parse_mode=ParseMode.MARKDOWN)
        return

    if step == "awaiting_keywords":
        keywords = [k.strip() for k in text.split(",") if k.strip()]
        if not keywords:
            await update.message.reply_text("⚠️ No keywords found. Please send at least one.")
            return
        data["keywords"]    = keywords
        data["single_file"] = True
        await _show_server_selection(update, ctx, uid, data, keywords)

    elif step in ("queued", "processing", "awaiting_server", "awaiting_savemode"):
        pos = _queue_pos(uid)
        if pos:
            await update.message.reply_text(
                f"⏳ Queued at *#{pos}*. Please wait. /cancel to leave.",
                parse_mode=ParseMode.MARKDOWN)
        else:
            await update.message.reply_text("⏳ Scan is running. /stop to stop it.")
    else:
        await update.message.reply_text("Send /start to begin.")


async def _show_server_selection(update, ctx, uid, data, keywords):
    free_on  = _db.get("free_enabled", True)
    vip_user = is_vip(uid)
    god_user = is_god(uid)
    if not free_on and not vip_user and not god_user:
        await update.message.reply_text(
            "🔴 *Free server is currently offline.*\n\nContact admin for VIP access. 👑",
            parse_mode=ParseMode.MARKDOWN)
        data["step"] = "idle"
        return
    data["step"] = "awaiting_server"
    kb = server_keyboard(uid)
    await update.message.reply_text(
        "🖥 *Select a Processing Server:*\n\n"
        "Choose a server with a low queue for the fastest results.",
        parse_mode=ParseMode.MARKDOWN,
        reply_markup=kb)

# ─────────────────────────────────────────────────────────────────────
#  Callback handler
# ─────────────────────────────────────────────────────────────────────
async def handle_callback(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    uid  = query.from_user.id
    data = user_state[uid]
    step = data.get("step", "idle")

    if step == "idle" and query.data not in ("check_membership",):
        await query.edit_message_text(
            "⚠️ *Session expired* (bot was restarted).\n\nSend /start to begin a new scan.",
            parse_mode=ParseMode.MARKDOWN)
        return

    if query.data == "check_membership":
        missing = await check_joined_channels(ctx.bot, uid)
        if missing:
            ch_lines = "\n".join(f"• `{c}`" for c in missing)
            keyboard = await build_channel_join_keyboard(missing)
            await query.edit_message_text(
                f"📢 *Still missing required channel(s)*\n\n{ch_lines}\n\n"
                f"Join above, then click *Check Membership* again.",
                parse_mode=ParseMode.MARKDOWN,
                reply_markup=keyboard)
        else:
            data["step"]     = "awaiting_links"
            data["links"]    = []
            data["keywords"] = []
            await query.edit_message_text(
                "✅ *Membership verified!*\n\n"
                "📎 Send your download link(s) (comma-separated):\n\n"
                "Example: `https://cdn1.example.xyz/file1.txt`",
                parse_mode=ParseMode.MARKDOWN)
        return

    if query.data.startswith("save:"):
        if data["step"] != "awaiting_savemode":
            await query.edit_message_text("⚠️ Session expired. Send /start to begin.")
            return
        choice = query.data.split(":")[1]
        data["single_file"] = (choice == "single")
        free_on  = _db.get("free_enabled", True)
        vip_user = is_vip(uid)
        god_user = is_god(uid)
        if not free_on and not vip_user and not god_user:
            await query.edit_message_text(
                "🔴 *Free server is currently offline.*\n\nContact admin for VIP access. 👑",
                parse_mode=ParseMode.MARKDOWN)
            data["step"] = "idle"
            return
        data["step"] = "awaiting_server"
        kb = server_keyboard(uid)
        await query.edit_message_text(
            "🖥 *Select a Processing Server:*\n\n"
            "Choose a server with a low queue for the fastest results.",
            parse_mode=ParseMode.MARKDOWN,
            reply_markup=kb)
        return

    if not query.data.startswith("server:"):
        return
    if data["step"] != "awaiting_server":
        await query.edit_message_text("⚠️ Session expired. Send /start to begin.")
        return

    if _db.get("locked", False):
        await query.edit_message_text(
            "🔒 *Bot is locked by admin.* Please try again later.",
            parse_mode=ParseMode.MARKDOWN)
        data["step"] = "idle"
        return

    choice      = query.data.split(":")[1]
    links       = data["links"]
    keywords    = data["keywords"]
    single_file = data.get("single_file", False)
    god_mode    = (choice == "god")
    vip_mode    = (choice == "vip") or god_mode

    if god_mode and not is_god(uid):
        await query.edit_message_text("🚫 God Mode is for admins only.")
        return
    if choice == "vip" and not is_vip(uid):
        await query.edit_message_text("🚫 You don't have VIP access.")
        return
    if not vip_mode and not _db.get("free_enabled", True):
        await query.edit_message_text("🔴 Free server is currently offline.")
        return

    server_label = "GOD MODE Server" if god_mode else ("VIP Server 2" if vip_mode else "Free Server")
    await query.edit_message_text(
        f"✅ *Job Sent to {server_label}!*\n\n"
        f"The server will download your file and send you the results when finished.\n"
        f"(Type /cancel at any time to abort)",
        parse_mode=ParseMode.MARKDOWN)

    job = Job(uid=uid, chat_id=query.message.chat_id,
              links=links, keywords=keywords, bot=ctx.bot,
              vip=vip_mode, god=god_mode, single_file=single_file)
    data["step"] = "queued"

    async with _queue_lock:
        _queue_list.append(job)
        await _job_queue.put(job)

# ─────────────────────────────────────────────────────────────────────
#  Entry point
# ─────────────────────────────────────────────────────────────────────
def main():
    global _job_queue, _queue_lock
    _job_queue  = asyncio.Queue()
    _queue_lock = asyncio.Lock()

    if not BOT_TOKEN:
        log.critical("BOT_TOKEN not set — exiting.")
        return

    log.info("Starting ZY Combo Scanner Bot v8.5 ULTRA — 64-part CDN engine…")

    app = (
        Application.builder()
        .token(BOT_TOKEN)
        .read_timeout(60)
        .write_timeout(120)
        .connect_timeout(30)
        .pool_timeout(60)
        .build()
    )

    app.add_handler(CommandHandler("start",               cmd_start))
    app.add_handler(CommandHandler("stop",                cmd_stop))
    app.add_handler(CommandHandler("cancel",              cmd_cancel))
    app.add_handler(CommandHandler("queue",               cmd_queue))
    app.add_handler(CommandHandler("vipinfo",             cmd_vipinfo))
    app.add_handler(CommandHandler("redeem",              cmd_redeem))
    app.add_handler(CommandHandler("stats",               cmd_stats))
    app.add_handler(CommandHandler("broadcast",           cmd_broadcast))
    app.add_handler(CommandHandler("addvip",              cmd_addvip))
    app.add_handler(CommandHandler("rmvip",               cmd_rmvip))
    app.add_handler(CommandHandler("viptrial",            cmd_viptrial))
    app.add_handler(CommandHandler("subscribers",         cmd_subscribers))
    app.add_handler(CommandHandler("addfreeserver",       cmd_addfreeserver))
    app.add_handler(CommandHandler("rmfreeserver",        cmd_rmfreeserver))
    app.add_handler(CommandHandler("addrequiredchannel",  cmd_addrequiredchannel))
    app.add_handler(CommandHandler("rmrequiredchannel",   cmd_rmrequiredchannel))
    app.add_handler(CommandHandler("lockall",             cmd_lockall))
    app.add_handler(CommandHandler("unlockall",           cmd_unlockall))
    app.add_handler(CommandHandler("setlinklimit",        cmd_setlinklimit))
    app.add_handler(CommandHandler("setfreeserverlimit",  cmd_setfreeserverlimit))
    app.add_handler(CommandHandler("genkey",              cmd_genkey))
    app.add_handler(CommandHandler("listkeys",            cmd_listkeys))
    app.add_handler(CommandHandler("rmkey",               cmd_rmkey))
    app.add_handler(CallbackQueryHandler(handle_callback))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_message))

    async def post_init(application: Application):
        from telegram import BotCommandScopeChat

        pending = _load_pending_job()
        if pending:
            log.info(f"Found pending job for uid={pending['uid']} — resuming…")
            try:
                resume_job = Job(
                    uid        = pending["uid"],
                    chat_id    = pending["chat_id"],
                    links      = pending["links"],
                    keywords   = pending["keywords"],
                    bot        = application.bot,
                    vip        = pending.get("vip", False),
                    god        = pending.get("god", False),
                    single_file= pending.get("single_file", True),
                )
                for done_idx in pending.get("done_indices", []):
                    kw_paths = {}
                    for kw in resume_job.keywords:
                        safe_kw = re.sub(r'[^\w]', '', kw) or "results"
                        p = RESULTS_DIR / f"link{done_idx}_{safe_kw[:80]}.txt"
                        if p.exists():
                            kw_paths[kw] = str(p)
                    resume_job.results[done_idx] = {
                        "status": "done",
                        "hits": {},
                        "result_paths": kw_paths,
                        "result_path": list(kw_paths.values())[0] if kw_paths else None,
                    }
                    resume_job.links_done += 1

                await application.bot.send_message(
                    chat_id=pending["chat_id"],
                    text=(
                        "♻️ *Bot restarted — resuming your scan!*\n\n"
                        f"Skipping {len(pending.get('done_indices', []))} already-completed link(s).\n"
                        "Continuing from where it left off…"
                    ),
                    parse_mode=ParseMode.MARKDOWN,
                )
                user_state[pending["uid"]]["step"] = "queued"
                async with _queue_lock:
                    _queue_list.append(resume_job)
                    await _job_queue.put(resume_job)
            except Exception as e:
                log.error(f"Failed to resume pending job: {e}\n{traceback.format_exc()}")
                _clear_pending_job()
                try:
                    await application.bot.send_message(
                        chat_id=pending["chat_id"],
                        text="⚠️ *Bot restarted* but could not resume your scan.\n\nPlease send /start to run again.",
                        parse_mode=ParseMode.MARKDOWN,
                    )
                except Exception:
                    pass

        public_commands = [
            BotCommand("start",   "Start a new scan"),
            BotCommand("stop",    "Stop scan (sends completed results)"),
            BotCommand("cancel",  "Cancel / leave queue"),
            BotCommand("queue",   "Check queue status"),
            BotCommand("vipinfo", "Check your VIP status"),
            BotCommand("redeem",  "Redeem a VIP key"),
        ]
        await application.bot.set_my_commands(public_commands)

        admin_commands = public_commands + [
            BotCommand("stats",               "📊 Bot statistics"),
            BotCommand("broadcast",           "📢 Broadcast message"),
            BotCommand("addvip",              "➕ Add VIP user"),
            BotCommand("rmvip",               "➖ Remove VIP user"),
            BotCommand("viptrial",            "⏱ Give VIP trial"),
            BotCommand("subscribers",         "👑 List VIP users"),
            BotCommand("genkey",              "🔑 Generate VIP key"),
            BotCommand("listkeys",            "📋 List active keys"),
            BotCommand("rmkey",               "🗑 Delete key"),
            BotCommand("addfreeserver",       "✅ Enable free server"),
            BotCommand("rmfreeserver",        "🔴 Disable free server"),
            BotCommand("lockall",             "🔒 Lock bot"),
            BotCommand("unlockall",           "🔓 Unlock bot"),
            BotCommand("setlinklimit",        "📏 Set VIP link limit"),
            BotCommand("setfreeserverlimit",  "📏 Set free server size limit"),
            BotCommand("addrequiredchannel",  "📢 Add required channel"),
            BotCommand("rmrequiredchannel",   "🗑 Remove required channel"),
        ]
        for admin_id in ADMIN_IDS:
            try:
                await application.bot.set_my_commands(
                    admin_commands,
                    scope=BotCommandScopeChat(chat_id=admin_id)
                )
            except Exception as e:
                log.warning(f"Could not set admin commands for {admin_id}: {e}")

        global _shutdown_event, _watchdog_task
        _shutdown_event = asyncio.Event()
        _watchdog_task  = asyncio.create_task(_watchdog_queue_worker(), name="queue_watchdog")
        log.info("Queue worker started.")

    async def post_stop(application: Application):
        log.info("Post-stop: signaling shutdown...")
        if _shutdown_event:
            _shutdown_event.set()
        try:
            _save_data()
        except Exception:
            pass
        await asyncio.sleep(0.5)

    async def post_shutdown(application: Application):
        log.info("Shutting down gracefully...")
        if _watchdog_task and not _watchdog_task.done():
            _watchdog_task.cancel()
            try:
                await asyncio.wait_for(_watchdog_task, timeout=5.0)
            except (asyncio.CancelledError, asyncio.TimeoutError):
                pass
        if _current_job:
            try:
                await cleanup_job(_current_job)
            except Exception:
                pass
        log.info("Shutdown complete.")

    async def on_error(update: object, context: ContextTypes.DEFAULT_TYPE):
        log.error(f"Unhandled exception: {context.error}", exc_info=context.error)
        if update and hasattr(update, "effective_chat") and update.effective_chat:
            try:
                await context.bot.send_message(
                    chat_id=update.effective_chat.id,
                    text="An unexpected error occurred. Please try again with /start.",
                )
            except Exception:
                pass

    app.post_init     = post_init
    app.post_stop     = post_stop
    app.post_shutdown = post_shutdown
    app.add_error_handler(on_error)

    log.info("Bot is running…")
    app.run_polling(
        allowed_updates=Update.ALL_TYPES,
        drop_pending_updates=True,
        close_loop=False,
        stop_signals=(signal.SIGINT, signal.SIGTERM),
    )


if __name__ == "__main__":
    main()
