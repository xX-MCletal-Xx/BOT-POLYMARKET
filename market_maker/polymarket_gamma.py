"""
Polymarket Gamma API feed for active BTC 5-minute markets.

Uses the deterministic slug approach:
  Every BTC 5-min market has slug: btc-updown-5m-{window_start_timestamp}
  where window_start = now - (now % 300), always divisible by 300.

  We CALCULATE the slug from the clock and query GET /events?slug=<slug>
  directly — one targeted call, zero scanning, zero regex.

Provides:
  - market_spread:     Current YES bid-ask spread (probability units)
  - seconds_to_expiry: Time until market closes
  - best_bid / best_ask: Live order book top of book

═══════════════════════════════════════════════════════════
FIXES APPLIED (vs original polymarket_gamma.py):

  FIX 1 — WS auth failure now retries instead of permanently exiting.
           On 401/403/404, we wait 30s and try again indefinitely.
           REST poll interval also drops to 1s when WS is down.

  FIX 2 — _handle_book_msg() now correctly handles price_change events
           in BOTH directions (bid can drop, ask can rise).
           size=0 events now trigger a full CLOB REST book re-fetch
           instead of being silently ignored.

  FIX 3 — Market window rotation now resets _best_bid/_best_ask to
           (0.0, 1.0) immediately so stale old-window prices never
           bleed into the new window.

  FIX 4 — _clob_book_loop() now uses the CLOB REST /book endpoint
           (token_id based) instead of the Gamma API, which caches
           aggressively and can be 10-30s stale.

  FIX 5 — Staleness guard: if no price update in >5s, the REST
           emergency poller fires immediately to recover.
═══════════════════════════════════════════════════════════
"""

import asyncio
import json
import time
from datetime import datetime, timezone

import aiohttp
from loguru import logger

try:
    import websockets
    HAS_WEBSOCKETS = True
except ImportError:
    HAS_WEBSOCKETS = False

_GAMMA_BASE  = "https://gamma-api.polymarket.com"
_CLOB_REST   = "https://clob.polymarket.com"
_WINDOW      = 300   # 5-minute markets

# How long without a price update before emergency REST poll kicks in (seconds)
_STALE_THRESHOLD = 5.0

# How long to wait before retrying WS after auth error (seconds)
_WS_AUTH_RETRY   = 30.0


def _current_slug(offset: int = 0) -> str:
    """
    Calculate the deterministic slug for a BTC 5-min market window.

    offset=0  → current window
    offset=-1 → previous window (fallback if current isn't live yet)
    offset=1  → next window (check ahead)
    """
    now = int(time.time())
    window_start = now - (now % _WINDOW) + (offset * _WINDOW)
    return f"btc-updown-5m-{window_start}"


class PolymarketGammaFeed:
    """
    Polls the Polymarket Gamma API using deterministic slugs, and supplements
    bid/ask with a CLOB WebSocket subscription for sub-second book updates.

    Price update priority (fastest to slowest):
      1. CLOB WebSocket book snapshots + price_change events  (~50ms)
      2. CLOB REST /book?token_id=X  (1-2s emergency poll)
      3. Gamma REST /markets/{id}    (3s normal poll)
      4. Gamma REST /events?slug=… (10s full refresh)
    """

    CLOB_WS = "wss://clob.polymarket.com/ws/"

    def __init__(self, poll_interval: float = 10.0):
        self._poll_interval = poll_interval
        self._running = False
        self._task: asyncio.Task | None = None

        # Cached market state
        self._condition_id: str | None = None
        self._market_id: str | None = None
        self._best_bid: float = 0.0
        self._best_ask: float = 1.0
        self._end_date_iso: str | None = None
        self._last_update: float = 0.0
        self._last_slug: str = ""
        self._yes_token_id: str | None = None
        self._no_token_id: str | None = None

        # Persistent HTTP session (created in start(), closed in stop())
        self._session: aiohttp.ClientSession | None = None

        # Fallback tracking
        self._slug_miss_count: int = 0
        self._using_cached_market: bool = False

        # FIX 1: WS state tracking — whether WS is currently providing live prices
        self._ws_task: asyncio.Task | None = None
        self._subscribed_cid: str | None = None
        self._ws_alive: bool = False          # True only when WS is connected and receiving

        # FIX 2: Track the full book so we can correctly handle removals
        self._bid_levels: dict[float, float] = {}   # price → size
        self._ask_levels: dict[float, float] = {}   # price → size

        # Emergency re-fetch flag (set by size=0 handler)
        self._need_book_refresh: bool = False

    # ── Lifecycle ────────────────────────────────────────────────────────────

    async def start(self):
        self._running = True
        self._session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=10)
        )
        await self._fetch_current()
        self._task = asyncio.create_task(self._poll_loop())

        # FIX 4: CLOB REST book poller (uses /book?token_id=X, not Gamma)
        asyncio.create_task(self._clob_book_loop(), name="clob_book_rest")

        # FIX 5: Staleness watchdog — fires emergency REST if prices go quiet
        asyncio.create_task(self._staleness_watchdog(), name="stale_watchdog")

        if HAS_WEBSOCKETS:
            self._ws_task = asyncio.create_task(
                self._ws_book_listener(), name="clob_book_ws"
            )
        else:
            logger.warning("PolymarketGamma: websockets not installed, using REST-only bid/ask")

    async def stop(self):
        self._running = False
        for task in [self._ws_task, self._task]:
            if task and not task.done():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        if self._session and not self._session.closed:
            await self._session.close()
            self._session = None

    # ── Polling ───────────────────────────────────────────────────────────────

    async def _poll_loop(self):
        """Full Gamma REST refresh every poll_interval seconds."""
        while self._running:
            await asyncio.sleep(self._poll_interval)
            await self._fetch_current()

    # ── FIX 4: CLOB REST book loop ────────────────────────────────────────────

    async def _clob_book_loop(self):
        """
        Fast REST book poll using the CLOB /book?token_id=X endpoint.

        This is the real orderbook, not the Gamma cache. Runs every 2s normally,
        or every 1s when WS is down (FIX 1) or a book refresh was requested (FIX 2).
        """
        _loop_count = 0
        while self._running:
            # Dynamic interval: tighten when WS is dead or emergency refresh needed
            interval = 1.0 if (not self._ws_alive or self._need_book_refresh) else 2.0
            await asyncio.sleep(interval)

            token_id = self._yes_token_id
            _loop_count += 1

            # Diagnostic: every 10 loops log token state so we can confirm it's populated
            if _loop_count % 10 == 1:
                logger.info(
                    f"CLOB REST loop #{_loop_count}: "
                    f"yes_token_id={token_id!r} "
                    f"no_token_id={self._no_token_id!r} "
                    f"condition_id={str(self._condition_id or '')[:16]!r} "
                    f"ws_alive={self._ws_alive}"
                )

            if not token_id:
                logger.warning(
                    "CLOB REST: yes_token_id is None — cannot fetch live prices. "
                    "Check that _parse() is finding clobTokenIds in the Gamma response."
                )
                continue

            self._need_book_refresh = False

            bid, ask = await self._fetch_clob_book(token_id)
            if bid > 0 and ask < 1.0 and bid < ask:
                changed = (abs(bid - self._best_bid) > 0.0001 or
                           abs(ask - self._best_ask) > 0.0001)
                self._best_bid = bid
                self._best_ask = ask
                self._last_update = time.time()
                if changed:
                    logger.debug(
                        f"CLOB REST: bid={bid:.4f} ask={ask:.4f} "
                        f"({'WS down' if not self._ws_alive else 'refresh'})"
                    )
            else:
                # Log every failure so we know whether it's a bad token, empty book,
                # HTTP error, or the bid/ask guard rejecting a valid response
                logger.warning(
                    f"CLOB REST: book fetch returned unusable values "
                    f"bid={bid} ask={ask} for token_id={token_id!r:.40} "
                    f"— check HTTP status and response shape in _fetch_clob_book"
                )

    async def _fetch_clob_book(self, token_id: str) -> tuple[float, float]:
        """
        Hit CLOB REST /book?token_id=X and return (best_bid, best_ask).
        This is the authoritative real-time orderbook, not a Gamma cache.

        Also tries the Gamma prices endpoint as a fallback if CLOB returns
        an empty or malformed book, since some markets use a different
        orderbook format or require the token_id in a different field.
        """
        # ── Attempt 1: CLOB /book?token_id=X ────────────────────────────────
        try:
            async with self._session.get(
                f"{_CLOB_REST}/book",
                params={"token_id": token_id},
                timeout=aiohttp.ClientTimeout(total=3),
            ) as resp:
                status = resp.status
                raw_text = await resp.text()

                if status != 200:
                    logger.warning(
                        f"CLOB /book HTTP {status} for token {token_id!r:.40} "
                        f"— body: {raw_text[:200]}"
                    )
                else:
                    try:
                        data = json.loads(raw_text)
                    except json.JSONDecodeError:
                        logger.warning(f"CLOB /book non-JSON response: {raw_text[:200]}")
                        data = {}

                    bids = data.get("bids") or []
                    asks = data.get("asks") or []

                    logger.debug(
                        f"CLOB /book raw: {len(bids)} bids, {len(asks)} asks "
                        f"| top bid={bids[0] if bids else 'none'} "
                        f"top ask={asks[0] if asks else 'none'}"
                    )

                    best_bid = float(bids[0]["price"]) if bids else 0.0
                    best_ask = float(asks[0]["price"]) if asks else 1.0

                    if best_bid > 0 and best_ask < 1.0:
                        return best_bid, best_ask

                    logger.warning(
                        f"CLOB /book returned empty sides: bids={len(bids)} asks={len(asks)} "
                        f"— trying Gamma prices fallback"
                    )

        except Exception as e:
            logger.warning(f"CLOB /book exception: {e} — trying Gamma prices fallback")

        # ── Attempt 2: Gamma /markets/{id} prices fallback ───────────────────
        # Used when CLOB /book fails or returns empty sides.
        # Gamma caches but is better than showing a frozen price indefinitely.
        if self._market_id:
            try:
                async with self._session.get(
                    f"{_GAMMA_BASE}/markets/{self._market_id}",
                    timeout=aiohttp.ClientTimeout(total=3),
                ) as resp:
                    if resp.status == 200:
                        data     = await resp.json()
                        best_bid = data.get("bestBid")
                        best_ask = data.get("bestAsk")
                        prices   = data.get("outcomePrices") or []
                        spread   = float(data.get("spread") or 0.01)

                        if best_bid is not None and best_ask is not None:
                            logger.debug(
                                f"Gamma fallback prices: bid={best_bid} ask={best_ask}"
                            )
                            return float(best_bid), float(best_ask)

                        if prices:
                            mid = float(prices[0])
                            bid = max(0.01, mid - spread / 2)
                            ask = min(0.99, mid + spread / 2)
                            logger.debug(
                                f"Gamma fallback outcomePrices: mid={mid:.4f} "
                                f"→ bid={bid:.4f} ask={ask:.4f}"
                            )
                            return bid, ask
            except Exception as e:
                logger.warning(f"Gamma prices fallback exception: {e}")

        return 0.0, 1.0

    # ── FIX 5: Staleness watchdog ─────────────────────────────────────────────

    async def _staleness_watchdog(self):
        """
        Checks every second whether prices have gone stale.
        If no update in _STALE_THRESHOLD seconds, forces an immediate CLOB REST
        book fetch and logs a warning.
        """
        while self._running:
            await asyncio.sleep(1.0)
            if not self._yes_token_id:
                continue
            age = time.time() - self._last_update
            if age > _STALE_THRESHOLD and self._last_update > 0:
                logger.warning(
                    f"Price stale for {age:.1f}s — forcing CLOB REST refresh "
                    f"(WS alive={self._ws_alive})"
                )
                bid, ask = await self._fetch_clob_book(self._yes_token_id)
                if bid > 0 and ask < 1.0:
                    self._best_bid = bid
                    self._best_ask = ask
                    self._last_update = time.time()
                    logger.info(f"Stale recovery: bid={bid:.4f} ask={ask:.4f}")

    # ── FIX 1: CLOB WebSocket (retry on auth error) ───────────────────────────

    async def _ws_book_listener(self) -> None:
        """
        Maintain a persistent CLOB WebSocket connection and subscribe to the
        'book' channel for the active condition_id.

        FIX 1: Previously, HTTP 401/403/404 caused a permanent exit.
               Now we retry after _WS_AUTH_RETRY seconds, indefinitely.
               During WS downtime, _ws_alive=False causes _clob_book_loop
               to poll every 1s instead of 2s to compensate.
        """
        while self._running:
            try:
                async with websockets.connect(
                    self.CLOB_WS, ping_interval=20, ping_timeout=10
                ) as ws:
                    self._ws_alive = True
                    self._subscribed_cid = None
                    logger.info("PolymarketGamma WS: connected to CLOB book channel")

                    while self._running:
                        cid = self._condition_id
                        if cid and cid != self._subscribed_cid:
                            await ws.send(json.dumps({
                                "type": "subscribe",
                                "channel": "book",
                                "market": cid,
                            }))
                            self._subscribed_cid = cid
                            logger.debug(
                                f"PolymarketGamma WS: subscribed to book for {cid[:16]}…"
                            )

                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=2.0)
                            self._handle_book_msg(raw)
                        except asyncio.TimeoutError:
                            pass  # no message yet; loop to check for cid rotation

            except asyncio.CancelledError:
                self._ws_alive = False
                return

            except Exception as exc:
                self._ws_alive = False
                self._subscribed_cid = None
                exc_str = str(exc)

                # FIX 1: Previously returned permanently here. Now we retry.
                if any(f"HTTP {c}" in exc_str for c in ("404", "401", "403")):
                    logger.warning(
                        f"PolymarketGamma WS: auth error ({exc_str.strip()}) — "
                        f"CLOB REST will cover at 1s intervals. "
                        f"Retrying WS in {_WS_AUTH_RETRY:.0f}s."
                    )
                    # REST poller will automatically tighten to 1s (ws_alive=False)
                    await asyncio.sleep(_WS_AUTH_RETRY)
                else:
                    logger.warning(
                        f"PolymarketGamma WS: disconnected ({exc}); reconnecting in 5s"
                    )
                    await asyncio.sleep(5)

        self._ws_alive = False

    # ── FIX 2: Book message handler (bidirectional updates + size=0) ──────────

    def _handle_book_msg(self, raw: str) -> None:
        """
        Parse a CLOB WebSocket message and update top-of-book bid/ask.

        FIX 2a — Full book snapshot: replaces entire level book. Correct.

        FIX 2b — price_change events now update in BOTH directions:
                  - bid can drop (if better bid was removed or a new lower one posted)
                  - ask can rise (if better ask was removed)
                  Previously only bid↑ and ask↓ were applied.

        FIX 2c — size=0 events (level removals) no longer ignored.
                  We remove the level from our tracked book and recompute
                  top-of-book. If the removed level WAS the top, we set
                  _need_book_refresh=True so the REST poller fetches the
                  real book immediately.
        """
        try:
            msgs = json.loads(raw)
            if not isinstance(msgs, list):
                msgs = [msgs]

            for msg in msgs:
                etype = msg.get("event_type")

                if etype == "book":
                    # Full snapshot — rebuild our level book entirely
                    buys  = msg.get("buys")  or []
                    sells = msg.get("sells") or []

                    self._bid_levels = {
                        float(l["price"]): float(l["size"]) for l in buys
                    }
                    self._ask_levels = {
                        float(l["price"]): float(l["size"]) for l in sells
                    }

                    if self._bid_levels:
                        self._best_bid = max(self._bid_levels)
                    if self._ask_levels:
                        self._best_ask = min(self._ask_levels)

                    self._last_update = time.time()
                    logger.debug(
                        f"WS book snapshot: bid={self._best_bid:.4f} "
                        f"ask={self._best_ask:.4f} "
                        f"({len(buys)} bids, {len(sells)} asks)"
                    )

                elif etype == "price_change":
                    changed = False
                    for change in msg.get("changes") or []:
                        side  = change.get("side", "").lower()
                        price = float(change.get("price", 0))
                        size  = float(change.get("size", 0))

                        if side == "buy":
                            if size == 0:
                                # FIX 2c: Level removed — pop it from our book
                                was_top = (price == self._best_bid)
                                self._bid_levels.pop(price, None)
                                if was_top:
                                    # Best bid disappeared — recompute or ask REST
                                    if self._bid_levels:
                                        self._best_bid = max(self._bid_levels)
                                        changed = True
                                    else:
                                        # Book is now empty on bid side — need full refresh
                                        self._need_book_refresh = True
                            else:
                                # FIX 2b: Add/update level and recompute top
                                self._bid_levels[price] = size
                                new_top = max(self._bid_levels)
                                if new_top != self._best_bid:
                                    self._best_bid = new_top
                                    changed = True

                        elif side == "sell":
                            if size == 0:
                                # FIX 2c: Level removed — pop it from our book
                                was_top = (price == self._best_ask)
                                self._ask_levels.pop(price, None)
                                if was_top:
                                    if self._ask_levels:
                                        self._best_ask = min(self._ask_levels)
                                        changed = True
                                    else:
                                        self._need_book_refresh = True
                            else:
                                # FIX 2b: Add/update level and recompute top
                                self._ask_levels[price] = size
                                new_top = min(self._ask_levels)
                                if new_top != self._best_ask:
                                    self._best_ask = new_top
                                    changed = True

                    if changed:
                        self._last_update = time.time()
                        logger.debug(
                            f"WS price_change: bid={self._best_bid:.4f} "
                            f"ask={self._best_ask:.4f}"
                        )

        except Exception as exc:
            logger.debug(f"PolymarketGamma WS parse error: {exc}")

    # ── Fetching ──────────────────────────────────────────────────────────────

    async def _fetch_current(self):
        """Fetch the current 5-min window market using its deterministic slug."""
        # Try current window → next (pre-published) → previous (just ended)
        for offset in [0, 1, -1]:
            slug = _current_slug(offset)
            market = await self._fetch_by_slug(slug)
            if market:
                self._slug_miss_count = 0
                self._parse(market, slug)
                return

        # All slug offsets missed
        self._slug_miss_count += 1

        # After 3 consecutive misses, try tag-based search as fallback
        if self._slug_miss_count >= 3:
            market = await self._fetch_by_tag_search()
            if market:
                self._slug_miss_count = 0
                self._parse(market, slug=f"tag-fallback-{int(time.time())}")
                return

        # Log only once when we first fall back to cached data
        if self._condition_id and not self._using_cached_market:
            self._using_cached_market = True
            logger.debug(
                f"Gamma: using cached market {(self._condition_id or '')[:16]}… "
                f"(slug miss #{self._slug_miss_count})"
            )
        elif not self._condition_id:
            logger.debug("Gamma: no active 5-min BTC market found for current window")

    async def _fetch_by_slug(self, slug: str) -> dict | None:
        """Query GET /events?slug=<slug> and return the first market inside."""
        try:
            session = self._session or aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=10)
            )
            async with session.get(
                f"{_GAMMA_BASE}/events",
                params={"slug": slug},
            ) as resp:
                if resp.status != 200:
                    logger.debug(f"Gamma slug {slug}: HTTP {resp.status}")
                    return None
                events = await resp.json()

            if not events:
                return None

            event = events[0]
            markets = event.get("markets") or []
            if not markets:
                return None

            market = markets[0]
            market["_event_endDate"] = event.get("endDate") or event.get("endDateIso") or ""
            market["_event_title"]   = event.get("title") or ""
            return market

        except Exception as e:
            logger.debug(f"Gamma fetch error for slug {slug}: {e}")
            return None

    async def _fetch_by_tag_search(self) -> dict | None:
        """
        Fallback: query GET /events?tag=btc&closed=false&limit=5
        and find any 5-minute BTC UP/DOWN market by title keyword.
        """
        try:
            session = self._session or aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=10)
            )
            async with session.get(
                f"{_GAMMA_BASE}/events",
                params={"tag": "btc", "closed": "false", "limit": "5"},
            ) as resp:
                if resp.status != 200:
                    return None
                events = await resp.json()

            for event in (events or []):
                title = (event.get("title") or event.get("slug") or "").lower()
                if not any(kw in title for kw in ("5m", "5-min", "updown-5m", "5 min")):
                    continue
                markets = event.get("markets") or []
                if not markets:
                    continue
                market = markets[0]
                market["_event_endDate"] = event.get("endDate") or event.get("endDateIso") or ""
                market["_event_title"]   = event.get("title") or ""
                logger.info(f"Gamma tag-fallback: found market '{market['_event_title']}'")
                return market

        except Exception as e:
            logger.debug(f"Gamma tag-fallback error: {e}")
        return None

    # ── Parsing ───────────────────────────────────────────────────────────────

    def _parse(self, market: dict, slug: str):
        new_cid = market.get("conditionId") or market.get("id")

        # FIX 3: When the condition_id rotates (new market window), immediately
        # reset bid/ask to (0.0, 1.0) so stale old-window prices never bleed in.
        # The level books are also wiped so WS events from the old market can't
        # accidentally update the new one.
        if new_cid and new_cid != self._condition_id:
            old = (self._condition_id or "none")[:16]
            logger.info(
                f"Gamma: market window rotated {old}… → {str(new_cid)[:16]}… "
                f"— resetting bid/ask to (0.0, 1.0)"
            )
            self._best_bid   = 0.0
            self._best_ask   = 1.0
            self._bid_levels = {}
            self._ask_levels = {}
            # Force an immediate CLOB REST fetch for the new market
            self._need_book_refresh = True

        self._using_cached_market = False
        self._condition_id = new_cid
        self._market_id    = str(market.get("id") or "")
        self._last_slug    = slug

        # Use event-level endDate (most reliable)
        self._end_date_iso = (
            market.get("_event_endDate")
            or market.get("endDate")
            or market.get("endDateIso")
            or ""
        )

        # Bid/ask from Gamma response — only use as seed if we have nothing better yet
        if self._best_bid == 0.0 and self._best_ask == 1.0:
            if market.get("bestBid") is not None and market.get("bestAsk") is not None:
                self._best_bid = float(market["bestBid"])
                self._best_ask = float(market["bestAsk"])
            else:
                prices     = market.get("outcomePrices") or []
                raw_spread = float(market.get("spread") or 0.01)
                if prices:
                    mid            = float(prices[0])
                    self._best_bid = max(0.01, mid - raw_spread / 2)
                    self._best_ask = min(0.99, mid + raw_spread / 2)

        # Extract YES / NO token IDs
        clob_ids = market.get("clobTokenIds") or []
        outcomes  = market.get("outcomes") or []
        for i, tid in enumerate(clob_ids):
            if not tid:
                continue
            label = outcomes[i].lower() if i < len(outcomes) else ""
            if label in ("up", "yes", "1") or i == 0:
                self._yes_token_id = tid
            elif label in ("down", "no", "0") or i == 1:
                self._no_token_id = tid

        # Legacy fallback: old tokens array format
        for token in market.get("tokens", []):
            outcome = token.get("outcome", "").lower()
            tid     = token.get("token_id")
            if outcome in ("yes", "up", "1") and tid:
                self._yes_token_id = tid
            elif outcome in ("no", "down", "0") and tid:
                self._no_token_id = tid

        self._last_update = time.time()
        logger.debug(
            f"Gamma: {market.get('_event_title', slug)} | "
            f"expiry={self.seconds_to_expiry:.0f}s | "
            f"bid={self._best_bid:.4f} ask={self._best_ask:.4f} "
            f"spread={self.market_spread:.4f}"
        )

    # ── Public properties ─────────────────────────────────────────────────────

    @property
    def seconds_to_expiry(self) -> float:
        if not self._end_date_iso:
            return 300.0
        try:
            end_dt    = datetime.fromisoformat(self._end_date_iso.replace("Z", "+00:00"))
            remaining = (end_dt - datetime.now(timezone.utc)).total_seconds()
            return max(0.0, remaining)
        except Exception:
            return 300.0

    @property
    def market_spread(self) -> float:
        return max(0.0, min(self._best_ask - self._best_bid, 1.0))

    @property
    def best_bid(self) -> float:
        return self._best_bid

    @property
    def best_ask(self) -> float:
        return self._best_ask

    @property
    def yes_token_id(self) -> str | None:
        return self._yes_token_id

    @property
    def no_token_id(self) -> str | None:
        return self._no_token_id

    @property
    def is_fresh(self) -> bool:
        """True if we received a price update within the last 5 seconds."""
        return (time.time() - self._last_update) < _STALE_THRESHOLD

    @property
    def price_age(self) -> float:
        """Seconds since last price update. Useful for dashboards."""
        return time.time() - self._last_update

    def get_snapshot_fields(self) -> dict:
        return {
            "market_spread":    self.market_spread,
            "seconds_to_expiry": self.seconds_to_expiry,
        }

    def status(self) -> dict:
        return {
            "condition_id":      (self._condition_id or "N/A")[:20],
            "slug":              self._last_slug,
            "best_bid":          f"{self._best_bid:.4f}",
            "best_ask":          f"{self._best_ask:.4f}",
            "spread":            f"{self.market_spread:.4f}",
            "seconds_to_expiry": f"{self.seconds_to_expiry:.0f}s",
            "price_age_s":       f"{self.price_age:.1f}s",
            "fresh":             self.is_fresh,
            "ws_alive":          self._ws_alive,
            "cached":            self._using_cached_market,
            "slug_misses":       self._slug_miss_count,
        }