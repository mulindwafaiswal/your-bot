import os
import json
import time
import math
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

BUY_SIZE = 3
BUY_CAP = 0.60
MAX_BUY_ATTEMPTS = 10
BUY_RETRY_DELAY_SECONDS = 0.75

HTTP_TIMEOUT = 20

# No trimming anymore. Keep all logs in memory.
MAX_LOG_LINES = None

# Small buffer so the bucket is definitely over before being finalized/replaced
BUCKET_CLOSE_BUFFER_SECONDS = 1

WINNER_HIGH_THRESHOLD = 0.90
WINNER_LOW_THRESHOLD = 0.10

# NEW LOGIC
TAKE_PROFIT_PRICE = 0.96
DAILY_TARGET_SCORE = 3.0
DAILY_STOP_SCORE = -5.0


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


def extract_any_float(obj: Any, candidate_keys: List[str]) -> Optional[float]:
    if not isinstance(obj, dict):
        return None

    for key in candidate_keys:
        if key in obj:
            value = safe_float(obj.get(key), None)
            if value is not None:
                return value
    return None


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
    token_ids = json.loads(token_ids_raw) if isinstance(token_ids_raw, str) else token_ids_raw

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
    mapping["outcomes"] = outcomes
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


def infer_fill_from_order_response(resp: Any, requested_size: float) -> Dict[str, Any]:
    result = {
        "filled": False,
        "filled_size": 0.0,
        "status_text": "unknown",
    }

    if resp is None:
        result["status_text"] = "no_response"
        return result

    if not isinstance(resp, dict):
        result["status_text"] = "non_dict_response"
        return result

    status_candidates = [
        resp.get("status"),
        resp.get("state"),
        resp.get("orderStatus"),
        resp.get("order_status"),
    ]
    status_text = None
    for item in status_candidates:
        if item is not None:
            status_text = str(item).strip().lower()
            break
    result["status_text"] = status_text or "unknown"

    filled_size = extract_any_float(
        resp,
        [
            "filledSize",
            "filled_size",
            "matchedSize",
            "matched_size",
            "sizeMatched",
            "size_matched",
            "executed_size",
            "executedSize",
        ],
    )

    if filled_size is None:
        nested_candidates = [
            resp.get("order"),
            resp.get("data"),
            resp.get("result"),
        ]
        for nested in nested_candidates:
            filled_size = extract_any_float(
                nested,
                [
                    "filledSize",
                    "filled_size",
                    "matchedSize",
                    "matched_size",
                    "sizeMatched",
                    "size_matched",
                    "executed_size",
                    "executedSize",
                ],
            )
            if filled_size is not None:
                break

    if filled_size is None:
        filled_size = 0.0

    result["filled_size"] = filled_size

    filled_flag_candidates = [
        resp.get("filled"),
        resp.get("isFilled"),
        resp.get("is_filled"),
    ]
    explicit_filled = None
    for item in filled_flag_candidates:
        if isinstance(item, bool):
            explicit_filled = item
            break

    if explicit_filled is True:
        result["filled"] = True
        return result

    if filled_size > 0:
        result["filled"] = True
        return result

    if status_text in {"filled", "matched", "executed"}:
        result["filled"] = True
        if result["filled_size"] == 0.0:
            result["filled_size"] = requested_size
        return result

    return result


def parse_resolution_winner(event_json: Dict[str, Any]) -> Optional[str]:
    try:
        markets = event_json.get("markets") or []
        if not markets:
            return None

        market = markets[0]

        outcomes_raw = market.get("outcomes")
        outcomes = json.loads(outcomes_raw) if isinstance(outcomes_raw, str) else outcomes_raw
        if not outcomes or len(outcomes) != 2:
            return None

        def normalize_outcome_name(name: str) -> Optional[str]:
            if name is None:
                return None
            s = str(name).strip().lower()
            if "up" in s or s == "yes":
                return "UP"
            if "down" in s or s == "no":
                return "DOWN"
            return None

        explicit_candidates = [
            market.get("winner"),
            market.get("winningOutcome"),
            market.get("winning_outcome"),
            event_json.get("winner"),
            event_json.get("winningOutcome"),
            event_json.get("winning_outcome"),
        ]
        for candidate in explicit_candidates:
            side = normalize_outcome_name(candidate)
            if side:
                return side

        outcome_prices_raw = market.get("outcomePrices")
        if outcome_prices_raw is None:
            outcome_prices_raw = event_json.get("outcomePrices")

        outcome_prices = None
        if outcome_prices_raw is not None:
            outcome_prices = json.loads(outcome_prices_raw) if isinstance(outcome_prices_raw, str) else outcome_prices_raw

        if isinstance(outcome_prices, list) and len(outcome_prices) == 2:
            p0 = safe_float(outcome_prices[0], None)
            p1 = safe_float(outcome_prices[1], None)

            if p0 is not None and p1 is not None:
                side0 = normalize_outcome_name(outcomes[0])
                side1 = normalize_outcome_name(outcomes[1])

                if p0 >= 0.99 and side0:
                    return side0
                if p1 >= 0.99 and side1:
                    return side1

                if p0 >= WINNER_HIGH_THRESHOLD and p1 <= WINNER_LOW_THRESHOLD and side0:
                    return side0
                if p1 >= WINNER_HIGH_THRESHOLD and p0 <= WINNER_LOW_THRESHOLD and side1:
                    return side1

        return None
    except Exception:
        return None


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

    buy_attempts: int = 0
    last_buy_attempt_time: Optional[float] = None
    buy_sent: bool = False
    buy_filled: bool = False
    filled_size: float = 0.0
    buy_resp: Optional[Any] = None

    no_price_logged: bool = False

    lowest_price_after_qualified: Optional[float] = None

    # NEW
    entry_price: Optional[float] = None
    sold: bool = False
    sold_price: Optional[float] = None
    take_profit_hit: bool = False


@dataclass
class BucketState:
    bucket_ts: int
    slug: str
    event_title: str
    up: SideState
    down: SideState

    bought_side: Optional[str] = None
    bucket_expired_logged: bool = False
    bucket_summary_saved: bool = False

    # NEW
    trade_result: Optional[str] = None
    trade_score: Optional[float] = None

    def side(self, name: str) -> SideState:
        return self.up if name == "UP" else self.down

    def bought_side_state(self) -> Optional[SideState]:
        if self.bought_side == "UP":
            return self.up
        if self.bought_side == "DOWN":
            return self.down
        return None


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
        self.last_completed_bucket: Optional[Dict[str, Any]] = None

        self.status = "STOPPED"
        self.logs: List[str] = []
        self._outside_hours_logged = False

        # NEW
        self.daily_score: float = 0.0
        self.daily_stop_hit: bool = False
        self.score_day: str = now_tr().strftime("%Y-%m-%d")

    def start(self):
        if self.is_running():
            self._log("Bot is already running.")
            return

        self._stop_event.clear()

        with self._lock:
            self.current_bucket_state = None
            self.last_bucket_processed = None
            self.last_completed_bucket = None
            self._outside_hours_logged = False
            self.status = "STARTING"
            self._reset_daily_score_if_needed()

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

    def get_logs(self, limit: Optional[int] = 100) -> List[str]:
        with self._lock:
            if limit is None or limit <= 0:
                return list(self.logs)
            return self.logs[-limit:]

    def get_status(self) -> Dict[str, Any]:
        dt = now_tr()
        session_start, session_end = active_session_bounds(dt)

        with self._lock:
            self._reset_daily_score_if_needed()

            data = {
                "status": self.status,
                "running": self.is_running(),
                "now_tr": fmt_dt(dt),
                "in_active_hours": in_active_hours(dt),
                "session_start": fmt_dt(session_start),
                "session_end": fmt_dt(session_end),
                "daily_score": self.daily_score,
                "daily_stop_hit": self.daily_stop_hit,
                "score_day": self.score_day,
                "take_profit_price": TAKE_PROFIT_PRICE,
                "daily_target_score": DAILY_TARGET_SCORE,
                "daily_stop_score": DAILY_STOP_SCORE,
                "current_bucket": None,
                "last_completed_bucket": self.last_completed_bucket,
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
                    "qualified_sides": self._qualified_sides_text(b),
                    "trade_result": b.trade_result,
                    "trade_score": b.trade_score,
                    "up": self._side_snapshot(b.up),
                    "down": self._side_snapshot(b.down),
                }

            return data

    def _log(self, msg: str):
        ts = now_tr().strftime("%H:%M:%S")
        line = "" if msg == "" else f"[{ts}] {msg}"

        with self._lock:
            self.logs.append(line)

        print(line, flush=True)

    def _qualified_sides_text(self, b: BucketState) -> str:
        names = []
        if b.up.qualified:
            names.append("UP")
        if b.down.qualified:
            names.append("DOWN")
        return " & ".join(names) if names else "None"

    def _side_hold_elapsed(self, s: SideState) -> int:
        if s.hold_start_time is None:
            return 0
        return max(0, int(time.time() - s.hold_start_time))

    def _side_snapshot(self, s: SideState) -> Dict[str, Any]:
        return {
            "name": s.name,
            "current_price": s.current_price,
            "hit_seen": s.hit_seen,
            "qualified": s.qualified,
            "qualification_closed": s.qualification_closed,
            "waiting_for_retrace": s.waiting_for_retrace,
            "buy_attempts": s.buy_attempts,
            "buy_sent": s.buy_sent,
            "buy_filled": s.buy_filled,
            "filled_size": s.filled_size,
            "hold_seconds_elapsed": self._side_hold_elapsed(s),
            "hold_seconds_target": HOLD_SECONDS,
            "lowest_price_after_qualified": s.lowest_price_after_qualified,
            "entry_price": s.entry_price,
            "sold": s.sold,
            "sold_price": s.sold_price,
            "take_profit_hit": s.take_profit_hit,
            "state_text": self._describe_side_state(s),
        }

    def _describe_side_state(self, s: SideState) -> str:
        parts = []

        if s.current_price is None:
            parts.append("Price: N/A")
        else:
            parts.append(f"Price: {s.current_price:.3f}")

        if s.lowest_price_after_qualified is not None:
            parts.append(f"Lowest: {s.lowest_price_after_qualified:.3f}")

        flags = []
        if s.hit_seen:
            if s.hold_start_time is not None and not s.qualified:
                flags.append(f"Hit 0.70, Holding {self._side_hold_elapsed(s)}/{HOLD_SECONDS}s")
            else:
                flags.append("Hit 0.70")
        if s.qualified:
            flags.append("Qualified")
        if s.buy_filled:
            flags.append("Bought")
        if s.take_profit_hit:
            flags.append("Sold @ 0.96")
        elif s.sold:
            flags.append("Sold")
        elif s.buy_attempts > 0 and not s.buy_filled:
            flags.append(f"Attempts {s.buy_attempts}/{MAX_BUY_ATTEMPTS}")
        if s.waiting_for_retrace and not s.buy_filled:
            flags.append(f"Waiting <= {BUY_CAP:.2f}")

        if flags:
            parts.append(", ".join(flags))

        return " | ".join(parts) if parts else "idle"

    def _update_lowest_price_after_qualified(self, s: SideState):
        if not s.qualified:
            return
        if s.current_price is None:
            return

        if s.lowest_price_after_qualified is None:
            s.lowest_price_after_qualified = s.current_price
        elif s.current_price < s.lowest_price_after_qualified:
            s.lowest_price_after_qualified = s.current_price

    def _reset_daily_score_if_needed(self):
        today = now_tr().strftime("%Y-%m-%d")
        if self.score_day != today:
            self.score_day = today
            self.daily_score = 0.0
            self.daily_stop_hit = False
            self._log("New day detected. Daily score reset. Bot can trade again.")

    def _compute_loss_score(self, buy_cap: float) -> float:
        raw_loss = -(buy_cap / (1 - buy_cap))
        return -(math.ceil(abs(raw_loss) * 2) / 2)

    def _apply_trade_score(self, score: float, result_text: str):
        self.daily_score += score
        self._log(f"Trade result recorded: {result_text} | score={score:.1f} | daily_score={self.daily_score:.1f}")

        if self.daily_score >= DAILY_TARGET_SCORE:
            self.daily_stop_hit = True
            self._log(
                f"Daily target reached ({self.daily_score:.1f} >= {DAILY_TARGET_SCORE:.1f}). "
                f"Bot stopped for the rest of today."
            )
        elif self.daily_score <= DAILY_STOP_SCORE:
            self.daily_stop_hit = True
            self._log(
                f"Daily stop reached ({self.daily_score:.1f} <= {DAILY_STOP_SCORE:.1f}). "
                f"Bot stopped for the rest of today."
            )

    def _record_bucket_result_if_needed(self, b: BucketState):
        if b.trade_result is not None:
            return

        bought = b.bought_side_state()
        if bought is None or not bought.buy_filled:
            return

        entry_price = bought.entry_price if bought.entry_price is not None else BUY_CAP

        if bought.take_profit_hit:
            b.trade_result = "POSITIVE"
            b.trade_score = 1.0
            self._apply_trade_score(1.0, "POSITIVE")
            return

        loss_score = self._compute_loss_score(entry_price)
        b.trade_result = "NEGATIVE"
        b.trade_score = loss_score
        self._apply_trade_score(loss_score, "NEGATIVE")

    def _build_last_completed_bucket_summary(self, b: BucketState) -> Dict[str, Any]:
        start_dt, end_dt = bucket_start_end(b.bucket_ts)

        winner = None
        winner_source = "unresolved"

        try:
            event_json = fetch_event_by_slug(b.slug)
            resolved_winner = parse_resolution_winner(event_json)
            if resolved_winner:
                winner = resolved_winner
                winner_source = "official_or_price_fallback"
        except Exception:
            pass

        bought = b.bought_side_state()

        return {
            "slug": b.slug,
            "event_title": b.event_title,
            "start": fmt_dt(start_dt),
            "end": fmt_dt(end_dt),
            "qualified_sides": self._qualified_sides_text(b),
            "up_qualified": b.up.qualified,
            "down_qualified": b.down.qualified,
            "bought_side": b.bought_side,
            "winner": winner,
            "winner_source": winner_source,
            "trade_result": b.trade_result,
            "trade_score": b.trade_score,
            "entry_price": bought.entry_price if bought else None,
            "sold_price": bought.sold_price if bought else None,
            "up_lowest_price_after_qualified": b.up.lowest_price_after_qualified,
            "down_lowest_price_after_qualified": b.down.lowest_price_after_qualified,
        }

    def _finalize_bucket_if_needed(self, b: Optional[BucketState]):
        if b is None:
            return

        bucket_end = b.bucket_ts + 15 * 60 + BUCKET_CLOSE_BUFFER_SECONDS
        if time.time() >= bucket_end and not b.bucket_expired_logged:
            self._process_bucket(b)

    def _run_loop(self):
        try:
            with self._lock:
                self.status = "INITIALIZING"

            self._log("Initializing client...")
            self.client = load_client()
            self._log("Client initialized successfully.")

            while not self._stop_event.is_set():
                dt = now_tr()

                with self._lock:
                    self._reset_daily_score_if_needed()
                    existing_bucket = self.current_bucket_state

                self._finalize_bucket_if_needed(existing_bucket)

                if not in_active_hours(dt):
                    if not self._outside_hours_logged:
                        session_start, session_end = active_session_bounds(dt)
                        self._log(
                            f"Outside active hours. Bot is idle now. "
                            f"Active session is {fmt_dt(session_start)} -> {fmt_dt(session_end)}"
                        )
                        self._outside_hours_logged = True

                    with self._lock:
                        self.status = "IDLE (outside 18:00-22:00 TRT)"

                    time.sleep(OUTSIDE_HOURS_SLEEP)
                    continue

                if self._outside_hours_logged:
                    self._log("Entered active hours. Bot is now watching markets.")
                    self._outside_hours_logged = False

                with self._lock:
                    if self.daily_stop_hit:
                        self.status = "STOPPED FOR TODAY"
                        time.sleep(OUTSIDE_HOURS_SLEEP)
                        continue

                    self.status = "RUNNING"
                    current_bucket_obj = self.current_bucket_state

                bucket_ts = compute_bucket()

                if self.last_bucket_processed != bucket_ts:
                    if current_bucket_obj is not None and not current_bucket_obj.bucket_expired_logged:
                        old_bucket_end = current_bucket_obj.bucket_ts + 15 * 60 + BUCKET_CLOSE_BUFFER_SECONDS
                        if time.time() < old_bucket_end:
                            time.sleep(POLL_SECONDS)
                            continue
                        else:
                            self._process_bucket(current_bucket_obj)

                    try:
                        b = self._prepare_bucket(bucket_ts)

                        with self._lock:
                            self.current_bucket_state = b
                            self.last_bucket_processed = bucket_ts

                        self._log("")
                        self._log("========================================================")
                        self._log("NEW MARKET")
                        self._log(f"Bucket: {b.slug}")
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
        bucket_end = b.bucket_ts + 15 * 60 + BUCKET_CLOSE_BUFFER_SECONDS

        if now_ts >= bucket_end:
            if b.bought_side is not None:
                self._record_bucket_result_if_needed(b)

            if not b.bucket_summary_saved:
                summary = self._build_last_completed_bucket_summary(b)
                with self._lock:
                    self.last_completed_bucket = summary
                b.bucket_summary_saved = True

            if not b.bucket_expired_logged:
                self._log("--------------------------------------------------------")
                self._log("BUCKET CLOSED")
                self._log(f"Qualified Side(s): {self._qualified_sides_text(b)}")
                self._log(f"Bought Side: {b.bought_side or 'None'}")

                winner = None
                if self.last_completed_bucket:
                    winner = self.last_completed_bucket.get("winner")

                if winner:
                    self._log(f"Winner: {winner}")
                else:
                    self._log("Winner: Not resolved yet")

                up_low = "N/A" if b.up.lowest_price_after_qualified is None else f"{b.up.lowest_price_after_qualified:.3f}"
                down_low = "N/A" if b.down.lowest_price_after_qualified is None else f"{b.down.lowest_price_after_qualified:.3f}"

                self._log(f"Lowest After Qualification (UP): {up_low}")
                self._log(f"Lowest After Qualification (DOWN): {down_low}")

                if b.trade_result is not None:
                    self._log(f"Trade Result: {b.trade_result}")
                    self._log(f"Trade Score: {b.trade_score:.1f}")

                self._log("--------------------------------------------------------")
                b.bucket_expired_logged = True

            return

        b.up.current_price = get_last_price(self.client, b.up.token_id)
        b.down.current_price = get_last_price(self.client, b.down.token_id)

        self._handle_no_price_log(b.up)
        self._handle_no_price_log(b.down)

        self._update_side_qualification(b.up, now_ts, bucket_first5_end)
        self._update_side_qualification(b.down, now_ts, bucket_first5_end)

        self._update_lowest_price_after_qualified(b.up)
        self._update_lowest_price_after_qualified(b.down)

        if b.bought_side is not None:
            bought = b.bought_side_state()
            if bought is not None and bought.buy_filled and not bought.sold:
                if bought.current_price is not None and bought.current_price >= TAKE_PROFIT_PRICE:
                    bought.sold = True
                    bought.take_profit_hit = True
                    bought.sold_price = bought.current_price
                    self._log(
                        f"{b.bought_side} hit take profit at {bought.current_price:.3f}. "
                        f"Trade marked POSITIVE (+1)."
                    )
                    self._record_bucket_result_if_needed(b)
            return

        if self.daily_stop_hit:
            return

        for side_name in ("UP", "DOWN"):
            s = b.side(side_name)

            if s.buy_filled:
                continue

            if s.qualified:
                s.waiting_for_retrace = True

                if s.buy_attempts >= MAX_BUY_ATTEMPTS:
                    s.waiting_for_retrace = False
                    continue

                if s.current_price is not None and s.current_price <= BUY_CAP:
                    self._try_buy_side(b, side_name)
                    if b.bought_side is not None:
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
                        s.lowest_price_after_qualified = px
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

        if s.buy_filled or b.bought_side is not None:
            return

        if s.current_price is None:
            self._log(f"Cannot buy {side_name}: current price unavailable.")
            return

        if s.buy_attempts >= MAX_BUY_ATTEMPTS:
            return

        now_ts = time.time()
        if s.last_buy_attempt_time is not None and (now_ts - s.last_buy_attempt_time) < BUY_RETRY_DELAY_SECONDS:
            return

        try:
            s.buy_attempts += 1
            s.last_buy_attempt_time = now_ts
            s.buy_sent = True

            resp = place_buy_fak(
                self.client,
                s.token_id,
                BUY_SIZE,
                BUY_CAP,
            )

            s.buy_resp = resp

            fill_info = infer_fill_from_order_response(resp, BUY_SIZE)
            s.filled_size = fill_info["filled_size"]

            if fill_info["filled"]:
                s.buy_filled = True
                s.waiting_for_retrace = False
                s.entry_price = BUY_CAP
                b.bought_side = side_name

                self._log(
                    f"BUY FILLED on {side_name} at cap {BUY_CAP:.2f} "
                    f"(filled_size={s.filled_size}, attempts={s.buy_attempts})"
                )
            else:
                self._log(
                    f"BUY NOT FILLED on {side_name} "
                    f"(attempt {s.buy_attempts}/{MAX_BUY_ATTEMPTS}, status={fill_info['status_text']})"
                )

        except Exception as e:
            self._log(f"Buy attempt failed for {side_name}: {e}")
