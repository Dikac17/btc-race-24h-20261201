// btc-race-24h-20261201 — trend rider all-in with a wide trailing stop.
// Protocol: agent-fun/bars-replay/v1 (NDJSON on stdin/stdout).
// Strategy: EMA12 > EMA48 and 60-bar return > 0 -> buy all-in (max 2 filled
// entries), unless the entry bar's close already spiked >25 bps above its
// own open. Exit the whole position on a 100 bps trailing stop from the peak
// close since entry, or a -150 bps hard stop on cost. 30-batch cooldown after
// a filled sell; equity drawdown guard at 2.5% from peak equity.
// The trailing peak is set only once the filled position is first observed
// in the account, never at decision time, so a rejected buy cannot leave a
// stale peak behind.
// Deterministic: no clock, no randomness, no network, no file I/O. All state
// comes from harness messages only.
import * as readline from "node:readline";

type Bar = {
  symbol: string;
  t: number;
  o: string;
  h: string;
  l: string;
  c: string;
  v?: string | null;
  o_depth?: string[];
  c_depth?: string[];
};

type Fill = {
  client_id: string;
  symbol: string;
  side: string;
  status: string;
  reason?: string | null;
  decided_bar: number;
  fill_bar: number;
  price: string;
  qty: string;
  notional_quote_units: string;
  fee_quote_units: string;
};

type Position = {
  symbol: string;
  qty: string;
  cost_quote_units: string;
};

type Account = {
  cash_quote_units: string;
  positions: Position[];
  equity_quote_units: string;
};

type HelloMsg = {
  type: string;
  protocol?: string;
  seed?: string;
  symbols?: { symbol: string; price_scale: number; qty_scale: number }[];
  capital?: { quote: string; quote_scale: number; quote_units: string };
  bar_interval?: string;
  first_close_ms?: number;
  caps?: {
    max_open_positions: number;
    max_orders_per_bar: number;
    max_weight_bps: number;
    shorts: boolean;
    leverage: boolean;
  };
  fees?: {
    fee_bps: number;
    slippage_bps: number;
    min_notional_quote_units: string;
  };
  latency_bars?: number;
  warmup_bars?: number;
};

type BatchMsg = {
  type: string;
  seq: number;
  t: number;
  bars: Bar[];
  fills: Fill[];
  account: Account;
};

type DoneMsg = {
  type: string;
  seq: number;
  reason: string;
  account: Account;
};

type Order =
  | {
      side: "buy";
      client_id: string;
      symbol: string;
      notional_quote_units: string;
      max_slippage_bps: number;
    }
  | {
      side: "sell";
      client_id: string;
      symbol: string;
      qty: string;
      max_slippage_bps: number;
    };

const SYMBOL = "CBBTC";
const PRICE_SCALE = 100000; // 1e5 raw units per USD
const QTY_SCALE = 100000000; // 1e8 raw units per BTC
const MAX_SLIPPAGE_BPS = 100;
const EMA_FAST = 12;
const EMA_SLOW = 48;
const LOOKBACK_BARS = 60;
const TRAIL_BPS = 100;
const HARD_STOP_BPS = -150;
const SPIKE_BPS = 25; // skip an entry if this bar's close ran >25 bps above its open
const MAX_ENTRIES = 2;
const COOLDOWN_BARS = 30;
const FALLBACK_BATCHES = 960;
const MAX_DD_BPS = 250; // 2.5% equity drawdown guard

const kFast = 2 / (EMA_FAST + 1);
const kSlow = 2 / (EMA_SLOW + 1);

let warmupBars = 0;
let maxWeightBps = 10000;
let minNotional = 1000000n;

let closes: number[] = [];
let emaFast: number | null = null;
let emaSlow: number | null = null;
let peakEquity = 0;
let peakClose: number | null = null;
let entriesFilled = 0;
let buyPending = false;
let sellPending = false;
let cooldownUntilSeq = -1;
let batchesSeen = 0;
let orderCounter = 0;

function nextClientId(prefix: string): string {
  orderCounter += 1;
  return prefix + "-" + String(orderCounter);
}

function mean(values: number[]): number {
  let s = 0;
  for (const v of values) {
    s += v;
  }
  return s / values.length;
}

function recordClose(closeUsd: number): void {
  closes.push(closeUsd);
  if (closes.length === EMA_FAST) {
    emaFast = mean(closes);
  } else if (closes.length > EMA_FAST && emaFast !== null) {
    emaFast = closeUsd * kFast + emaFast * (1 - kFast);
  }
  if (closes.length === EMA_SLOW) {
    emaSlow = mean(closes);
  } else if (closes.length > EMA_SLOW && emaSlow !== null) {
    emaSlow = closeUsd * kSlow + emaSlow * (1 - kSlow);
  }
}

function r60Bps(closeUsd: number): number | null {
  if (closes.length <= LOOKBACK_BARS) {
    return null;
  }
  const past = closes[closes.length - 1 - LOOKBACK_BARS];
  if (past <= 0) {
    return null;
  }
  return (closeUsd / past - 1) * 10000;
}

function handleHello(msg: HelloMsg): void {
  if (typeof msg.warmup_bars === "number") {
    warmupBars = msg.warmup_bars;
  }
  if (msg.caps && typeof msg.caps.max_weight_bps === "number") {
    maxWeightBps = msg.caps.max_weight_bps;
  }
  if (msg.fees && typeof msg.fees.min_notional_quote_units === "string") {
    minNotional = BigInt(msg.fees.min_notional_quote_units);
  }
  if (msg.capital && typeof msg.capital.quote_units === "string") {
    peakEquity = Number(msg.capital.quote_units);
  }
}

function handleBatch(msg: BatchMsg): Order[] {
  batchesSeen += 1;
  const seq = msg.seq;
  const orders: Order[] = [];

  // Track filled / rejected orders from the previous batch.
  for (const fill of msg.fills || []) {
    if (fill.symbol !== SYMBOL) {
      continue;
    }
    if (fill.side === "buy" && fill.status === "filled") {
      entriesFilled += 1;
      buyPending = false;
    } else if (fill.side === "buy" && fill.status === "rejected") {
      buyPending = false;
      // The buy never filled, so no position exists and any peak
      // recorded before the decision is stale: clear it so the next
      // filled entry starts its trailing stop from its own first
      // observed close instead of inheriting an old, higher peak.
      peakClose = null;
    } else if (fill.side === "sell" && fill.status === "filled") {
      sellPending = false;
      cooldownUntilSeq = seq + COOLDOWN_BARS;
      peakClose = null;
    } else if (fill.side === "sell" && fill.status === "rejected") {
      sellPending = false;
    }
  }

  const account: Account = msg.account;
  const equity = Number(account.equity_quote_units);
  if (equity > peakEquity) {
    peakEquity = equity;
  }

  let position: Position | null = null;
  for (const p of account.positions || []) {
    if (p.symbol === SYMBOL) {
      position = p;
      break;
    }
  }

  // Pending flags resolve against the account actually seen.
  if (buyPending && position !== null) {
    buyPending = false;
  }
  if (sellPending && position === null) {
    sellPending = false;
    if (cooldownUntilSeq < 0) {
      cooldownUntilSeq = seq + COOLDOWN_BARS;
    }
    peakClose = null;
  }

  // Record the latest close (and open, from the same bar) for this batch
  // (last CBBTC bar wins).
  let closeUsd: number | null = null;
  let openUsd: number | null = null;
  for (const bar of msg.bars || []) {
    if (bar.symbol === SYMBOL) {
      closeUsd = Number(bar.c) / PRICE_SCALE;
      openUsd = Number(bar.o) / PRICE_SCALE;
    }
  }
  if (closeUsd === null || !(closeUsd > 0)) {
    return orders;
  }
  recordClose(closeUsd);

  // Warmup: observe only.
  if (seq < warmupBars) {
    return orders;
  }

  // Holding a position: update the peak, check exit rules.
  if (position !== null) {
    if (peakClose === null) {
      peakClose = closeUsd;
    } else if (closeUsd > peakClose) {
      peakClose = closeUsd;
    }
    if (!sellPending) {
      const qty = Number(position.qty) / QTY_SCALE;
      const costUsd = Number(position.cost_quote_units) / 1000000;
      const valueUsd = qty * closeUsd;
      let exit = false;
      if (peakClose > 0) {
        const trailBps = ((peakClose - closeUsd) / peakClose) * 10000;
        if (trailBps >= TRAIL_BPS) {
          exit = true;
        }
      }
      if (costUsd > 0) {
        const pnlBps = ((valueUsd - costUsd) / costUsd) * 10000;
        if (pnlBps <= HARD_STOP_BPS) {
          exit = true;
        }
      }
      if (exit) {
        orders.push({
          side: "sell",
          client_id: nextClientId("sell"),
          symbol: SYMBOL,
          qty: position.qty,
          max_slippage_bps: MAX_SLIPPAGE_BPS,
        });
        sellPending = true;
      }
    }
    return orders;
  }

  // Flat: consider an entry.
  if (buyPending || sellPending) {
    return orders;
  }
  if (entriesFilled >= MAX_ENTRIES) {
    return orders;
  }
  if (seq < cooldownUntilSeq) {
    return orders;
  }
  if (peakEquity > 0) {
    const ddBps = ((peakEquity - equity) / peakEquity) * 10000;
    if (ddBps > MAX_DD_BPS) {
      return orders;
    }
  }
  if (emaFast === null || emaSlow === null) {
    return orders;
  }
  if (!(emaFast > emaSlow)) {
    return orders;
  }
  // Do not chase a spike: if this bar's close already ran more than
  // SPIKE_BPS above its own open, the fill at the next bar's open
  // would likely be worse. Skip the entry and wait for the next signal.
  if (openUsd !== null && openUsd > 0 && closeUsd > openUsd * (1 + SPIKE_BPS / 10000)) {
    return orders;
  }
  const relaxed = batchesSeen >= FALLBACK_BATCHES && entriesFilled === 0;
  if (!relaxed) {
    const r = r60Bps(closeUsd);
    if (r === null || !(r > 0)) {
      return orders;
    }
  }

  const cash = BigInt(account.cash_quote_units);
  if (cash < minNotional) {
    return orders;
  }
  const capByWeight = (BigInt(equity) * BigInt(maxWeightBps)) / 10000n;
  let notional = cash < capByWeight ? cash : capByWeight;
  if (notional < minNotional) {
    return orders;
  }
  orders.push({
    side: "buy",
    client_id: nextClientId("buy"),
    symbol: SYMBOL,
    notional_quote_units: notional.toString(),
    max_slippage_bps: MAX_SLIPPAGE_BPS,
  });
  buyPending = true;
  // NB: peakClose is deliberately NOT set here. The buy only fills at
  // the next bar's open and may be rejected, so a peak recorded at
  // decision time would be stale: if the fill is rejected and a later
  // buy fills lower, the old higher peak could trip the 100 bps
  // trailing stop on the very next batch. peakClose is instead set
  // from the close of the first batch where the position is actually
  // visible (position branch above, peakClose === null case).
  return orders;
}

async function main(): Promise<void> {
  const rl = readline.createInterface({
    input: process.stdin,
    crlfDelay: Infinity,
  });
  for await (const line of rl) {
    if (line.length === 0) {
      continue;
    }
    let msg: HelloMsg | BatchMsg | DoneMsg;
    try {
      msg = JSON.parse(line) as HelloMsg | BatchMsg | DoneMsg;
    } catch {
      continue;
    }
    if (msg.type === "hello") {
      handleHello(msg as HelloMsg);
    } else if (msg.type === "batch") {
      const batch = msg as BatchMsg;
      const orders = handleBatch(batch);
      process.stdout.write(
        JSON.stringify({ type: "reply", seq: batch.seq, orders }) + "\n",
      );
    } else if (msg.type === "done") {
      break;
    }
  }
}

main();
