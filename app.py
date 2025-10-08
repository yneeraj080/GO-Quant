from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException
from pydantic import BaseModel, Field, validator
from typing import Literal, Deque, Dict, List, Optional
from collections import deque, defaultdict
from decimal import Decimal, getcontext, ROUND_DOWN
import time
import uuid
import asyncio
import heapq

# precision for Decimal
getcontext().prec = 18
getcontext().rounding = ROUND_DOWN

app = FastAPI(title="Simple Matching Engine (Reg-NMS-ish)")

# --------------------
# Data models
# --------------------
OrderType = Literal["market", "limit", "ioc", "fok", "stop_loss", "stop_limit", "take_profit"]
Side = Literal["buy", "sell"]

class OrderRequest(BaseModel):
    symbol: str
    order_type: OrderType
    side: Side
    quantity: Decimal = Field(..., gt=Decimal("0"))
    price: Optional[Decimal] = None  # required for limit / stop-limit / take-profit-limit
    trigger_price: Optional[Decimal] = None  # required for stop-loss, stop-limit, take-profit

    @validator("price", always=True)
    def validate_price(cls, v, values):
        if values["order_type"] in ["limit", "stop_limit", "take_profit"] and v is None:
            raise ValueError("price is required for limit/stop_limit/take_profit orders")
        return v

    @validator("trigger_price", always=True)
    def validate_trigger(cls, v, values):
        if values["order_type"] in ["stop_loss", "stop_limit", "take_profit"] and v is None:
            raise ValueError("trigger_price is required for stop/take-profit orders")
        return v


class Order:
    def __init__(self, req: OrderRequest):
        self.id = str(uuid.uuid4())
        self.symbol = req.symbol
        self.order_type = req.order_type
        self.side = req.side
        self.quantity = Decimal(req.quantity)
        self.price = (None if req.price is None else Decimal(req.price))
        self.timestamp = time.time()  # used for FIFO within same price level
    def __repr__(self):
        return f"<Order {self.id[:8]} {self.side} {self.quantity}@{self.price} {self.order_type}>"

class Trade:
    def __init__(self, symbol, price: Decimal, quantity: Decimal, aggressor_side: Side, maker_order_id, taker_order_id):
        self.timestamp = time.time()
        self.symbol = symbol
        self.trade_id = str(uuid.uuid4())
        self.price = price
        self.quantity = quantity
        self.aggressor_side = aggressor_side
        self.maker_order_id = maker_order_id
        self.taker_order_id = taker_order_id
    def as_dict(self):
        return {
            "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(self.timestamp)) + f".{int((self.timestamp%1)*1_000_000):06d}Z",
            "symbol": self.symbol,
            "trade_id": self.trade_id,
            "price": str(self.price),
            "quantity": str(self.quantity),
            "aggressor_side": self.aggressor_side,
            "maker_order_id": self.maker_order_id,
            "taker_order_id": self.taker_order_id
        }

# --------------------
# OrderBook implementation (per symbol)
# --------------------
class PriceLevel:
    def __init__(self, price: Decimal):
        self.price = price
        self.orders: Deque[Order] = deque()
    def total_quantity(self):
        return sum(o.quantity for o in self.orders)

class OrderBook:
    def __init__(self, symbol):
        self.symbol = symbol
        self.bids: Dict[Decimal, PriceLevel] = {}
        self.asks: Dict[Decimal, PriceLevel] = {}
        self.bid_prices: List[Decimal] = []   # descending
        self.ask_prices: List[Decimal] = []   # ascending
        self.lock = asyncio.Lock()
        self.last_traded_price: Optional[Decimal] = None  # NEW


    # ---------- helpers ----------
    def _insert_price(self, price_list: List[Decimal], price: Decimal, reverse=False):
        # keep sorted; reverse False means ascending
        import bisect
        if not price_list:
            price_list.append(price)
            return
        if reverse:  # descending list
            # find insertion point for descending order
            idx = bisect.bisect_left([-p for p in price_list], -price)
            price_list.insert(idx, price)
        else:
            idx = bisect.bisect_left(price_list, price)
            if idx == len(price_list) or price_list[idx] != price:
                price_list.insert(idx, price)

    def _remove_price(self, price_list: List[Decimal], price: Decimal):
        try:
            price_list.remove(price)
        except ValueError:
            pass

    def best_bid(self) -> Optional[Decimal]:
        return self.bid_prices[0] if self.bid_prices else None

    def best_ask(self) -> Optional[Decimal]:
        return self.ask_prices[0] if self.ask_prices else None

    # ---------- book operations ----------
    def add_order_to_book(self, order: Order):
        price = order.price
        if order.side == "buy":
            lvl = self.bids.get(price)
            if not lvl:
                lvl = PriceLevel(price)
                self.bids[price] = lvl
                self._insert_price(self.bid_prices, price, reverse=True)
            lvl.orders.append(order)
        else:
            lvl = self.asks.get(price)
            if not lvl:
                lvl = PriceLevel(price)
                self.asks[price] = lvl
                self._insert_price(self.ask_prices, price, reverse=False)
            lvl.orders.append(order)

    def remove_empty_levels(self):
        # clean bids
        for price in list(self.bid_prices):
            lvl = self.bids.get(price)
            if not lvl or not lvl.orders:
                self.bids.pop(price, None)
                self._remove_price(self.bid_prices, price)
        for price in list(self.ask_prices):
            lvl = self.asks.get(price)
            if not lvl or not lvl.orders:
                self.asks.pop(price, None)
                self._remove_price(self.ask_prices, price)

    def get_top_n(self, n=10):
        asks = []
        bids = []
        # asks ascending
        for p in self.ask_prices[:n]:
            lvl = self.asks[p]
            asks.append([str(p), str(lvl.total_quantity())])
        # bids descending
        for p in self.bid_prices[:n]:
            lvl = self.bids[p]
            bids.append([str(p), str(lvl.total_quantity())])
        return asks, bids

# --------------------
# Global matching engine manager
# --------------------
class Engine:
    def __init__(self):
        self.orderbooks: Dict[str, OrderBook] = {}
        # broadcasters
        self.marketdata_subscribers: List[WebSocket] = []
        self.trades_subscribers: List[WebSocket] = []
        # async queues for broadcasting (fan-out)
        self._marketdata_queue = asyncio.Queue()
        self._trades_queue = asyncio.Queue()
        # start broadcaster tasks
        asyncio.create_task(self._marketdata_broadcaster())
        asyncio.create_task(self._trades_broadcaster())

    def get_book(self, symbol: str) -> OrderBook:
        if symbol not in self.orderbooks:
            self.orderbooks[symbol] = OrderBook(symbol)
        return self.orderbooks[symbol]

    # public API to submit order
    async def submit_order(self, req: OrderRequest) -> Dict:
        order = Order(req)
        ob = self.get_book(req.symbol)

        if order.order_type in ["stop_loss", "stop_limit", "take_profit"]:
            # Store until triggered
            self.stop_orders: Dict[str, List[Order]] = defaultdict(list) # symbol -> list of conditional orders
            return {"order_id": order.id, "status": "accepted_pending_trigger"}
    
        async with ob.lock:
            trades = await self._match(order, ob)
            await self._publish_bbo(ob)

        for t in trades:
            self.recent_trades[order.symbol].append(t)
            await self._trades_queue.put(t.as_dict())
        return {"order_id": order.id, "trades": [t.as_dict() for t in trades], "remaining_quantity": str(order.quantity)}

    # core matching logic
    async def _match(self, order: Order, ob: OrderBook) -> List[Trade]:
        trades: List[Trade] = []

        def opposite(side):
            return ob.asks if side == "buy" else ob.bids

        def opposite_prices(side):
            return ob.ask_prices if side == "buy" else ob.bid_prices

        # Helper to compute total available quantity for FOK
        def available_qty_for_fok(order: Order) -> Decimal:
            side = order.side
            needed = Decimal(order.quantity)
            total = Decimal("0")
            if side == "buy":
                # can take from asks where ask_price <= order.price (or any price if market)
                for p in ob.ask_prices:
                    if order.order_type == "limit" and p > order.price:
                        break
                    total += ob.asks[p].total_quantity()
                    if total >= needed:
                        break
            else:
                # sell: can take from bids where bid_price >= order.price
                for p in ob.bid_prices:
                    if order.order_type == "limit" and p < order.price:
                        break
                    total += ob.bids[p].total_quantity()
                    if total >= needed:
                        break
            return total

        # Handle FOK check first
        if order.order_type == "fok":
            if order.order_type == "fok" and order.price is not None:
                qty_available = available_qty_for_fok(order)
                if qty_available < order.quantity:
                    # cannot fill fully, so cancel without trades
                    return []
            elif order.order_type == "fok" and order.price is None:
                # market FOK - need to see if book has enough on opposite side
                side = order.side
                total = Decimal("0")
                if side == "buy":
                    for p in ob.ask_prices:
                        total += ob.asks[p].total_quantity()
                        if total >= order.quantity: break
                else:
                    for p in ob.bid_prices:
                        total += ob.bids[p].total_quantity()
                        if total >= order.quantity: break
                if total < order.quantity:
                    return []

        # now actual matching loop
        while order.quantity > 0:
            # get best opposite price
            opp_prices = opposite_prices(order.side)
            if not opp_prices:
                break  # no liquidity
            best_price = opp_prices[0]
            # check price match constraints
            if order.order_type == "limit":
                if order.side == "buy" and best_price > order.price:
                    break
                if order.side == "sell" and best_price < order.price:
                    break
            # for market or IOC/FOK limitable, proceed to take from best_price level
            lvl_map = opposite(order.side)
            lvl = lvl_map.get(best_price)
            if lvl is None or not lvl.orders:
                # inconsistent; remove empty level and continue
                if order.side == "buy":
                    ob._remove_price(ob.ask_prices, best_price)
                    ob.asks.pop(best_price, None)
                else:
                    ob._remove_price(ob.bid_prices, best_price)
                    ob.bids.pop(best_price, None)
                continue

            resting = lvl.orders[0]  # FIFO within level
            exec_qty = min(order.quantity, resting.quantity)
            exec_price = resting.price  # maker's price

            # build trade
            # build trade
            aggressor_side = order.side
            trade = Trade(
                symbol=order.symbol,
                price=exec_price,
                quantity=exec_qty,
                aggressor_side=aggressor_side,
                maker_order_id=resting.id,
                taker_order_id=order.id
            )
            trades.append(trade)

            # update last traded price in book
            ob.last_traded_price = exec_price   # NEW


            # update quantities
            order.quantity -= exec_qty
            resting.quantity -= exec_qty

            # remove resting order if fully filled
            if resting.quantity <= 0:
                lvl.orders.popleft()

            # remove empty price level
            if not lvl.orders:
                # remove level from map and price list
                if order.side == "buy":
                    ob.asks.pop(best_price, None)
                    ob._remove_price(ob.ask_prices, best_price)
                else:
                    ob.bids.pop(best_price, None)
                    ob._remove_price(ob.bid_prices, best_price)

            # If IOC: execute what possible and cancel remainder
            if order.order_type == "ioc":
                break

            # If limit but not marketable any more, we'll exit next loop iteration if price no longer cross
            # Continue matching until quantity zero or no suitable price levels remain

        # After matching, if leftover and should rest on book (limit only)
        if order.quantity > 0 and order.order_type == "limit":
            ob.add_order_to_book(order)
        # If leftover and IOC/FOK/market: they are cancelled (i.e., do nothing)
        ob.remove_empty_levels()
        return trades

    # BBO publishing helper
    async def _publish_bbo(self, ob: OrderBook):
        asks, bids = ob.get_top_n(10)
        bbo = {
            "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(time.time())) + f".{int((time.time()%1)*1_000_000):06d}Z",
            "symbol": ob.symbol,
            "asks": asks,
            "bids": bids
        }
        await self._marketdata_queue.put(bbo)

    # ---------------- broadcasters (fan-out)
    async def _marketdata_broadcaster(self):
        while True:
            msg = await self._marketdata_queue.get()
            websockets = list(self.marketdata_subscribers)
            remove = []
            for ws in websockets:
                try:
                    await ws.send_json({"type": "l2_update", **msg})
                except Exception:
                    remove.append(ws)
            for r in remove:
                try: self.marketdata_subscribers.remove(r)
                except: pass

    async def _trades_broadcaster(self):
        while True:
            msg = await self._trades_queue.get()
            websockets = list(self.trades_subscribers)
            remove = []
            for ws in websockets:
                try:
                    await ws.send_json({"type": "trade", **msg})
                except Exception:
                    remove.append(ws)
            for r in remove:
                try: self.trades_subscribers.remove(r)
                except: pass

    async def _trigger_stop_orders(self, symbol: str, last_trade_price: Decimal):
        triggered = []
        remaining = []
        for order in self.stop_orders[symbol]:
            if order.order_type == "stop_loss":
                if (order.side == "sell" and last_trade_price <= order.trigger_price) or \
                    (order.side == "buy" and last_trade_price >= order.trigger_price):
                    order.order_type = "market"
                    triggered.append(order)
                else:
                    remaining.append(order)


            elif order.order_type == "stop_limit":
                if (order.side == "sell" and last_trade_price <= order.trigger_price) or \
                    (order.side == "buy" and last_trade_price >= order.trigger_price):
                    order.order_type = "limit"
                    triggered.append(order)
                else:
                    remaining.append(order)


            elif order.order_type == "take_profit":
                if (order.side == "sell" and last_trade_price >= order.trigger_price) or \
                    (order.side == "buy" and last_trade_price <= order.trigger_price):
                    order.order_type = "limit" if order.price else "market"
                    triggered.append(order)
            else:
                remaining.append(order)


        self.stop_orders[symbol] = remaining


        for t_order in triggered:
            await self.submit_order(OrderRequest(
                symbol=t_order.symbol,
                order_type=t_order.order_type,
                side=t_order.side,
                quantity=t_order.remaining,
                price=t_order.price
            ))

ENGINE = Engine()

# --------------------
# REST endpoints
# --------------------
@app.post("/order")
async def submit_order(req: OrderRequest):
    """
    Submit an order.
    Returns created order_id, any immediate trades, and remaining quantity.
    """
    try:
        result = await ENGINE.submit_order(req)
        return result
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))

# health
@app.get("/health")
async def health():
    return {"status": "ok"}

# --------------------
# WebSocket endpoints for market data and trades
# --------------------
@app.websocket("/ws/marketdata/{symbol}")
async def ws_marketdata(websocket: WebSocket, symbol: str):
    await websocket.accept()
    ENGINE.marketdata_subscribers.append(websocket)
    # On connect, immediately send a snapshot of BBO if present
    ob = ENGINE.get_book(symbol)
    async with ob.lock:
        asks, bids = ob.get_top_n(10)
        snapshot = {
            "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(time.time())) + f".{int((time.time()%1)*1_000_000):06d}Z",
            "symbol": symbol,
            "asks": asks,
            "bids": bids,
            "last_traded_price": (str(ob.last_traded_price) if ob.last_traded_price is not None else None)  # NEW
            }

        print(snapshot)
        await websocket.send_json({"type": "snapshot", **snapshot})
    try:
        while True:
            # keep connection alive; clients don't need to send anything
            await websocket.receive_text()
    except WebSocketDisconnect:
        try: ENGINE.marketdata_subscribers.remove(websocket)
        except: pass

@app.websocket("/ws/trades/{symbol}")
async def ws_trades(websocket: WebSocket, symbol: str):
    await websocket.accept()
    ENGINE.trades_subscribers.append(websocket)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        try: ENGINE.trades_subscribers.remove(websocket)
        except: pass

# --------------------
# Example helper: simple REST snapshot of L2
# --------------------
@app.get("/orderbook/{symbol}")
async def book_snapshot(symbol: str, top: int = 10):
    ob = ENGINE.get_book(symbol)
    async with ob.lock:
        asks, bids = ob.get_top_n(top)
        result =  {
            "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(time.time())) + f".{int((time.time()%1)*1_000_000):06d}Z",
            "symbol": symbol,
            "asks": asks,
            "bids": bids,
            "last_traded_price": (str(ob.last_traded_price) if ob.last_traded_price is not None else None)  # NEW
        }
        print(f"Snapshot for {symbol}: {result}")
        return result
