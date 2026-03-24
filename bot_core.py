import os
import json
import time
import threading
import traceback
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Optional, Dict, Any, List

import requests
from dotenv import load_dotenv

from py_clob_client.client import ClobClient
from py_clob_client.clob_types import OrderArgs, OrderType
from py_clob_client.order_builder.constants import BUY

try:
    from zoneinfo import ZoneInfo
    TR_TZ = ZoneInfo("Europe/Istanbul")
except Exception:
    TR_TZ = timezone(timedelta(hours=3))


# ============================================================
# SETTINGS
# ============================================================
HOST = "https://clob.polymarket.com"
GAMMA = "https://gamma-api.polymarket.com"
CHAIN_ID = 137

SLUG_PREFIX = "eth-updown-15m"

ACTIVE_START_HOUR = 18
ACTIVE_END_HOUR = 22

POLL_SECONDS = 0.25
OUTSIDE_HOURS_SLEEP = 5

FIRST_WINDOW_SECONDS = 5 * 60
HOLD_SECONDS = 45
HIT_PRICE = 0.70
HOLD_FLOOR = 0.65

BUY_SIZE = 2
BUY_CAP = 0.60

HTTP_TIMEOUT = 20
MAX_LOG_LINES = 500


# ============================================================
# HELPERS
# ============================================================
def now_tr() -> datetime:
    return datetime.now(TR_TZ)


def fmt_dt(dt: datetime) -> str:
    return dt.astimezone(TR_TZ).strftime("%Y-%m-%d %H:%M:%S")


def unix_now() -> int:
    return int(time.time())


def compute_bucket(ts: Optional[int] = None) -> int:
    if ts is None:
        ts = unix_now()
    return (ts // 900) * 900


def bucket_start_end(bucket_ts: int):
    start = datetime.fromtimestamp(bucket_ts, tz=TR_TZ)
    end = start + timedelta(minutes=15)
    return start, end


def in_active_hours(dt: datetime) -> bool:
    start = dt.replace(hour=ACTIVE_START_HOUR, minute=0, second=0, microsecond=0)
    end = dt.replace(hour=ACTIVE_END_HOUR, minute=0, second=0, microsecond=0)
    return start <= dt < end


def active_session_bounds(dt: datetime):
    start = dt.replace(hour=ACTIVE_START_HOUR, minute=0, second=0, microsecond=0)
    end = dt.replace(hour=ACTIVE_END_HOUR, minute=0, second=0, microsecond=0)
    return start, end


def safe_float(x, default=None):
    try:
        if x is None or x == "":
            return default
        return float(x)
    except Exception:
        return default


# ============================================================
# POLYMARKET ACCESS
# ============================================================
def load_client() -> ClobClient:
    env_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env")
    load_dotenv(env_path)

    private_key = (os.getenv("PRIVATE_KEY") or "").strip().strip('"').strip("'")
    funder = (os.getenv("FUNDER_ADDRESS") or "").strip().strip('"').strip("'")
    signature_type = int((os.getenv("SIGNATURE_TYPE") or "1").strip())

    if not private_key.startswith("0x"):
        raise RuntimeError("PRIVATE_KEY missing or invalid in .env")
    if not funder.startswith("0x"):
        raise RuntimeError("FUNDER_ADDRESS missing or invalid in .env")

    client = ClobClient(
        HOST,
        key=private_key,
        chain_id=CHAIN_ID,
        signature_type=signature_type,
        funder=funder,
    )
    client.set_api_creds(client.create_or_derive_api_creds())
    return client


def fetch_event_by_slug(slug: str) -> Dict[str, Any]:
    url = f"{GAMMA}/events/slug/{slug}"
    r = requests.get(url, timeout=HTTP_TIMEOUT)
    if r.status_code != 200:
        raise RuntimeError(f"Gamma returned {r.status_code} for slug {slug}")
    return r.json()


def extract_up_down_tokens(event_json: Dict[str, Any]) -> Dict[str, Any]:
    markets = event_json.get("markets") or []
    if not markets:
        raise RuntimeError("No markets found in event JSON")

    market = markets[0]
    outcomes_raw = market.get("outcomes")
    token_ids_raw = market.get("clobTokenIds")

    if not outcomes_raw or not token_ids_raw:
        raise RuntimeError("Missing outcomes or clobTokenIds in market JSON")

    outcomes = json.loads(outcomes_raw) if isinstance(outcomes_raw, str) else outcomes_raw
    token_ids = json.loads(token_ids_raw) if isinstance(token_ids_raw, str) else token_ids

    if len(outcomes) != 2 or len(token_ids) != 2:
        raise RuntimeError("Expected binary market with exactly 2 outcomes")

    o0 = str(outcomes[0]).strip().lower()
    o1 = str(outcomes[1]).strip().lower()

    mapping = {}

    if "up" in o0 and "down" in o1:
        mapping["UP"] = token_ids[0]
        mapping["DOWN"] = token_ids[1]
    elif "down" in o0 and "up" in o1:
        mapping["UP"] = token_ids[1]
        mapping["DOWN"] = token_ids[0]
    elif o0 == "yes" and o1 == "no":
        mapping["UP"] = token_ids[0]
        mapping["DOWN"] = token_ids[1]
    elif o0 == "no" and o1 == "yes":
        mapping["UP"] = token_ids[1]
        mapping["DOWN"] = token_ids[0]
    else:
        raise RuntimeError(f"Could not map outcomes to UP/DOWN. Outcomes={outcomes}")

    mapping["event_title"] = event_json.get("title", "")
    mapping["market_slug"] = market.get("slug", "")
    return mapping


def get_last_price(client: ClobClient, token_id: str) -> Optional[float]:
    try:
        px = client.get_last_trade_price(token_id)

        if isinstance(px, (int, float, str)):
            return safe_float(px, None)

        if isinstance(px, dict):
            return safe_float(px.get("price"), None)

        if hasattr(px, "price"):
            return safe_float(px.price, None)

        return None
    except Exception:
        return None


def place_buy_fak(client: ClobClient, token_id: str, size: float, cap_price: float):
    order = OrderArgs(
        token_id=token_id,
        price=cap_price,
        size=size,
        side=BUY,
    )
    signed = client.create_order(order)
    return client.post_order(signed, OrderType.FAK)


# ============================================================
# STATE
# ============================================================
@dataclass
class SideState:
    name: str
    token_id: str
    current_price: Optional[float] = None

    hit_seen: bool = False
    hit_time: Optional[float] = None

    hold_start_time: Optional[float] = None
    qualified: bool = False
    qualified_time: Optional[float] = None

    qualification_closed: bool = False

    waiting_for_retrace: bool = False
    buy_sent: bool = False
    buy_resp: Optional[Any] = None

    no_price_logged: bool = False


@dataclass
class BucketState:
    bucket_ts: int
    slug: str
    event_title: str
    up: SideState
    down: SideState

    bought_side: Optional[str] = None
    bucket_expired_logged: bool = False

    def side(self, name: str) -> SideState:
        return self.up if name == "UP" else self.down


# ============================================================
# BOT CORE
# ============================================================
class EthBot:
    def __init__(self):
        self.client: Optional[ClobClient] = None

        self._thread: Optional[threading.Thread] = None
        self._stop_event = threading.Event()
        self._lock = threading.RLock()

        self.current_bucket_state: Optional[BucketState] = None
        self.last_bucket_processed: Optional[int] = None

        self.status = "STOPPED"
        self.logs: List[str] = []
        self._outside_hours_logged = False

    # --------------------------------------------------------
    # PUBLIC CONTROL
    # --------------------------------------------------------
    def start(self):
        if self.is_running():
            self._log("Bot is already running.")
            return

        self._stop_event.clear()

        with self._lock:
            self.current_bucket_state = None
            self.last_bucket_processed = None
            self._outside_hours_logged = False
            self.status = "STARTING"

        self._log("Bot start requested.")
        self._thread = threading.Thread(target=self._run_loop, daemon=True)
        self._thread.start()
        self._log("Worker thread launched.")

    def stop(self):
        self._stop_event.set()
        with self._lock:
            self.status = "STOPPING"
        self._log("Bot stop requested.")

    def is_running(self) -> bool:
        return self._thread is not None and self._thread.is_alive()

    def get_logs(self, limit: int = 100) -> List[str]:
        with self._lock:
            return self.logs[-limit:]

    def get_status(self) -> Dict[str, Any]:
        dt = now_tr()
        session_start, session_end = active_session_bounds(dt)

        with self._lock:
            data = {
                "status": self.status,
                "running": self.is_running(),
                "now_tr": fmt_dt(dt),
                "in_active_hours": in_active_hours(dt),
                "session_start": fmt_dt(session_start),
                "session_end": fmt_dt(session_end),
                "current_bucket": None,
            }

            b = self.current_bucket_state
            if b is not None:
                start_dt, end_dt = bucket_start_end(b.bucket_ts)
                data["current_bucket"] = {
                    "slug": b.slug,
                    "event_title": b.event_title,
                    "start": fmt_dt(start_dt),
                    "end": fmt_dt(end_dt),
                    "bought_side": b.bought_side,
                    "up": self._side_snapshot(b.up),
                    "down": self._side_snapshot(b.down),
                }

            return data

    # --------------------------------------------------------
    # INTERNAL UTILITIES
    # --------------------------------------------------------
    def _log(self, msg: str):
        ts = fmt_dt(now_tr())
        line = "" if msg == "" else f"[{ts}] {msg}"

        with self._lock:
            self.logs.append(line)
            if len(self.logs) > MAX_LOG_LINES:
                self.logs = self.logs[-MAX_LOG_LINES:]

        print(line, flush=True)

    def _side_snapshot(self, s: SideState) -> Dict[str, Any]:
        return {
            "name": s.name,
            "current_price": s.current_price,
            "hit_seen": s.hit_seen,
            "qualified": s.qualified,
            "qualification_closed": s.qualification_closed,
            "waiting_for_retrace": s.waiting_for_retrace,
            "buy_sent": s.buy_sent,
            "state_text": self._describe_side_state(s),
        }

    def _describe_side_state(self, s: SideState) -> str:
        parts = []

        if s.current_price is None:
            parts.append("no price")
        if s.hit_seen:
            parts.append(f"hit>={HIT_PRICE:.2f}")
        if s.hold_start_time is not None and not s.qualified and not s.qualification_closed:
            held = max(0, int(time.time() - s.hold_start_time))
            parts.append(f"holding>={HOLD_FLOOR:.2f} ({held}s)")
        if s.qualified:
            parts.append("QUALIFIED")
        if s.qualification_closed and not s.qualified:
            parts.append("window closed")
        if s.waiting_for_retrace:
            parts.append(f"waiting<={BUY_CAP:.2f}")
        if s.buy_sent:
            parts.append("BOUGHT")

        return ", ".join(parts) if parts else "idle"

    # --------------------------------------------------------
    # MAIN LOOP
    # --------------------------------------------------------
    def _run_loop(self):
        try:
            with self._lock:
                self.status = "INITIALIZING"

            self._log("Initializing client...")
            self.client = load_client()
            self._log("Client initialized successfully.")

            while not self._stop_event.is_set():
                dt = now_tr()

                if not in_active_hours(dt):
                    if not self._outside_hours_logged:
                        session_start, session_end = active_session_bounds(dt)
                        self._log(
                            f"Outside active hours. Bot is idle now. "
                            f"Active session is {fmt_dt(session_start)} -> {fmt_dt(session_end)}"
                        )
                        self._outside_hours_logged = True

                    with self._lock:
                        self.current_bucket_state = None
                        self.status = "IDLE (outside 18:00-22:00 TRT)"

                    time.sleep(OUTSIDE_HOURS_SLEEP)
                    continue

                if self._outside_hours_logged:
                    self._log("Entered active hours. Bot is now watching markets.")
                    self._outside_hours_logged = False

                with self._lock:
                    self.status = "RUNNING"

                bucket_ts = compute_bucket()

                if self.last_bucket_processed != bucket_ts:
                    try:
                        b = self._prepare_bucket(bucket_ts)

                        with self._lock:
                            self.current_bucket_state = b
                            self.last_bucket_processed = bucket_ts

                        self._log("")
                        self._log("========================================================")
                        self._log("NEW MARKET")
                        self._log(f"Bucket: {b.slug}")
                        self._log(f"Event: {b.event_title}")
                        self._log("========================================================")

                    except Exception as e:
                        with self._lock:
                            self.current_bucket_state = None
                        self._log(f"Could not prepare bucket {bucket_ts}: {e}")
                        time.sleep(1.0)
                        continue

                with self._lock:
                    b = self.current_bucket_state

                if b is not None:
                    self._process_bucket(b)

                time.sleep(POLL_SECONDS)

        except Exception as e:
            self._log(f"FATAL ERROR: {e}")
            self._log(traceback.format_exc())
        finally:
            with self._lock:
                self.status = "STOPPED"
            self._log("Bot stopped.")

    # --------------------------------------------------------
    # BUCKET HANDLING
    # --------------------------------------------------------
    def _prepare_bucket(self, bucket_ts: int) -> BucketState:
        slug = f"{SLUG_PREFIX}-{bucket_ts}"
        event_json = fetch_event_by_slug(slug)
        mapping = extract_up_down_tokens(event_json)

        return BucketState(
            bucket_ts=bucket_ts,
            slug=slug,
            event_title=mapping["event_title"],
            up=SideState(name="UP", token_id=mapping["UP"]),
            down=SideState(name="DOWN", token_id=mapping["DOWN"]),
        )

    def _process_bucket(self, b: BucketState):
        now_ts = time.time()
        bucket_first5_end = b.bucket_ts + FIRST_WINDOW_SECONDS
        bucket_end = b.bucket_ts + 15 * 60

        if now_ts >= bucket_end:
            if b.bought_side and not b.bucket_expired_logged:
                self._log(f"Bucket expired. Position on {b.bought_side} was held until expiry.")
                b.bucket_expired_logged = True
            return

        b.up.current_price = get_last_price(self.client, b.up.token_id)
        b.down.current_price = get_last_price(self.client, b.down.token_id)

        self._handle_no_price_log(b.up)
        self._handle_no_price_log(b.down)

        self._update_side_qualification(b.up, now_ts, bucket_first5_end)
        self._update_side_qualification(b.down, now_ts, bucket_first5_end)

        if b.bought_side is not None:
            return

        for side_name in ("UP", "DOWN"):
            s = b.side(side_name)

            if s.qualified and not s.buy_sent:
                s.waiting_for_retrace = True

                if s.current_price is not None and s.current_price <= BUY_CAP:
                    self._try_buy_side(b, side_name)
                    break

    def _handle_no_price_log(self, s: SideState):
        if s.current_price is None:
            if not s.no_price_logged:
                self._log(f"{s.name} price is unavailable from API right now.")
                s.no_price_logged = True
        else:
            if s.no_price_logged:
                self._log(f"{s.name} price feed is back: {s.current_price:.3f}")
            s.no_price_logged = False

    def _update_side_qualification(self, s: SideState, now_ts: float, first5_end_ts: int):
        px = s.current_price

        if px is None or s.qualified or s.qualification_closed:
            return

        within_first5 = now_ts <= first5_end_ts

        if within_first5 and (not s.hit_seen) and px >= HIT_PRICE:
            s.hit_seen = True
            s.hit_time = now_ts
            self._log(f"{s.name} hit {HIT_PRICE:.2f}+ within first 5 minutes. Current price: {px:.3f}")

        if s.hit_seen:
            if within_first5 and px >= HOLD_FLOOR:
                if s.hold_start_time is None:
                    s.hold_start_time = now_ts
                    self._log(f"{s.name} started continuous hold at or above {HOLD_FLOOR:.2f}")
                else:
                    held_for = now_ts - s.hold_start_time

                    if (s.hold_start_time + HOLD_SECONDS) <= first5_end_ts and held_for >= HOLD_SECONDS:
                        s.qualified = True
                        s.qualified_time = now_ts
                        s.waiting_for_retrace = True
                        self._log(
                            f"{s.name} stayed at or above {HOLD_FLOOR:.2f} continuously for "
                            f"{HOLD_SECONDS} seconds WITHIN first 5 minutes and is now QUALIFIED"
                        )
            else:
                if s.hold_start_time is not None:
                    held_for = int(now_ts - s.hold_start_time)
                    if within_first5:
                        self._log(
                            f"{s.name} broke the continuous hold after {held_for} seconds "
                            f"because price dropped to {px:.3f}"
                        )
                s.hold_start_time = None

        if now_ts > first5_end_ts and not s.qualified:
            s.qualification_closed = True
            s.hold_start_time = None
            if s.hit_seen:
                self._log(f"{s.name} did not finish the full {HOLD_SECONDS}s hold within the first 5 minutes.")

    def _try_buy_side(self, b: BucketState, side_name: str):
        s = b.side(side_name)

        if s.buy_sent or b.bought_side is not None:
            return

        if s.current_price is None:
            self._log(f"Cannot buy {side_name}: current price unavailable.")
            return

        try:
            resp = place_buy_fak(
                self.client,
                s.token_id,
                BUY_SIZE,
                BUY_CAP,
            )

            s.buy_sent = True
            s.buy_resp = resp
            s.waiting_for_retrace = False
            b.bought_side = side_name

            self._log(
                f"TRADE PLACED: BUY -> {side_name} {BUY_SIZE} shares @ cap {BUY_CAP:.2f}. "
                f"Observed price: {s.current_price:.3f}"
            )
            self._log("Holding this position until expiry.")
            self._log(f"Buy response: {resp}")

        except Exception as e:
            self._log(f"Failed buying {side_name}: {e}")