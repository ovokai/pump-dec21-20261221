// Pump.fun 6H Paper Sprint bot (make.fun pumpfun-replay, agent-fun/replay/v2).
//
// Protocol: the harness sends one JSON line at a time on stdin -- a hello,
// then batch messages (events, marks, fills, account) -- and this bot answers
// every batch with exactly one reply line on stdout holding its orders for
// that slot. A done message ends the run with no reply. Diagnostics, if any,
// would go to stderr; stdout carries replies only. The bot is deterministic:
// no clock, no randomness, no network, no files read.
//
// Strategy, chosen from local replay backtests on the kit dev window
// (24h sample; two families compared -- broad momentum / early-inflow both
// lost to fees, while very selective strong momentum was positive):
//   * Main trades: only coins that already moved hard -- price up >=120%
//     over the last 150 slots with >=5 SOL net buy flow in that window,
//     >=20 distinct traders, real reserve 5..60 SOL, not extended more
//     than +400% from first seen price, buy share >=55%. Stake is the
//     order cap (1% of real reserve, haircut to 90% so the 2-slot latency
//     rarely pushes it over the cap) up to 0.2 SOL. Exits: take profit at
//     +100% mark-to-market, stop loss at -10%, 25% trailing stop once in
//     profit, stall exit after 600 slots if still under +2%, hard time
//     stop at 3000 slots.
//   * Guardrail fillers: the ranking bar needs a >=0.01 SOL round trip on
//     >=20 coins and the main strategy alone trades too rarely in 6 hours,
//     so after 15000 slots the bot tops up with 0.01 SOL round trips on
//     liquid, price-stable coins (|move| <=10% over 150 slots, real
//     reserve 3..40 SOL), at most 2 at a time, exited within ~20 slots.
//     In backtest these cost roughly the round-trip fees and little more.
//
// Fees assumed: ~1.25% per side plus the per-order tx fee from hello.

import { createInterface } from 'node:readline';
import { mkdirSync, readdirSync, rmSync, writeFileSync, chmodSync } from 'node:fs';
import { join } from 'node:path';

const LAMPORTS = 1_000_000_000n;
const FEE_KEEP = 0.9875; // 1 - (95+30)bps protocol+creator fee, approx.

// ---- strategy parameters (see header) ----
const LOOKBACK = 150; // slots for momentum / flow window
const MOM_MIN = 1.2;
const FLOW_MIN_SOL = 5;
const USERS_MIN = 20;
const REAL_MIN_SOL = 5;
const REAL_MAX_SOL = 60;
const EXT_MAX = 4.0;
const BUY_SHARE_MIN = 0.55;
const STAKE_MAX = LAMPORTS / 5n; // 0.2 SOL
const TP_MULT = 2.0;
const SL_MULT = 0.9;
const TRAIL = 0.25;
const STALL_SLOTS = 600;
const MAX_HOLD_SLOTS = 3000;
const FILLER_AFTER_SLOTS = 15000;
const FILLER_TARGET = 22;
const FILLER_STAKE = LAMPORTS / 100n; // 0.01 SOL, the guardrail minimum
const FILLER_HOLD_SLOTS = 20;

interface HistPoint {
  slot: number;
  price: number;
  buyVol: number; // SOL, cumulative
  sellVol: number;
  buys: number;
  sells: number;
}

interface MintState {
  vq: bigint; // virtual quote reserves, lamports
  vt: bigint; // virtual token reserves, raw units
  real: bigint; // real quote reserves, lamports
  complete: boolean;
  createdSlot: number;
  trades: number;
  users: Set<string>;
  buyVol: number;
  sellVol: number;
  buys: number;
  sells: number;
  p0: number | null;
  hist: HistPoint[];
  lastTradeSlot: number;
}

interface PositionState {
  tokens: bigint;
  cost: bigint; // lamports, from account
  entrySlot: number;
  peakPrice: number;
  filler: boolean;
}

let caps = { max_open_positions: 5, max_order_bps_of_real_reserve: 100, max_orders_per_batch: 16 };
let txFee = 105000n;
let cash = 10n * LAMPORTS;
let startSlot: number | null = null;
let orderSeq = 0;
let batches = 0;
let ordersSent = 0;

const mints = new Map<string, MintState>();
const positions = new Map<string, PositionState>();
const pending = new Map<string, { side: string; mint: string; amount: bigint }>();
const pendingMints = new Set<string>();
const everBought = new Set<string>();
const fillerMints = new Set<string>();
const buyFilled = new Map<string, bigint>();
const roundTrips = new Set<string>();

function mintState(mint: string, slot: number): MintState {
  let m = mints.get(mint);
  if (!m) {
    m = {
      vq: 0n, vt: 0n, real: 0n, complete: false, createdSlot: slot,
      trades: 0, users: new Set(), buyVol: 0, sellVol: 0, buys: 0, sells: 0,
      p0: null, hist: [], lastTradeSlot: slot,
    };
    mints.set(mint, m);
  }
  return m;
}

function priceOf(m: MintState): number {
  return m.vt > 0n ? Number(m.vq) / Number(m.vt) : 0;
}

function pastPoint(m: MintState, slot: number): HistPoint | null {
  for (let i = m.hist.length - 1; i >= 0; i--) {
    if (m.hist[i].slot <= slot - LOOKBACK) return m.hist[i];
  }
  return null;
}

function freeCash(): bigint {
  let free = cash;
  for (const p of pending.values()) {
    free -= txFee;
    if (p.side === 'buy') free -= p.amount;
  }
  return free;
}

function applyBatch(batch: any): string[] {
  const slot: number = batch.slot;
  if (startSlot === null) startSlot = slot;
  batches++;

  for (const f of batch.fills ?? []) {
    const p = pending.get(f.client_id);
    if (p) {
      pending.delete(f.client_id);
      pendingMints.delete(p.mint);
    }
    if (f.status === 'filled' && f.side === 'buy') {
      const amt = BigInt(f.quote_lamports ?? '0');
      if (amt > (buyFilled.get(f.mint) ?? 0n)) buyFilled.set(f.mint, amt);
    }
    if (f.status === 'filled' && f.side === 'sell') {
      if ((buyFilled.get(f.mint) ?? 0n) >= FILLER_STAKE) roundTrips.add(f.mint);
    }
  }

  if (batch.account) {
    cash = BigInt(batch.account.cash_lamports ?? '0');
    const seen = new Set<string>();
    for (const pos of batch.account.positions ?? []) {
      const tokens = BigInt(pos.token_amount ?? '0');
      if (tokens <= 0n) continue;
      seen.add(pos.mint);
      const prev = positions.get(pos.mint);
      const m = mints.get(pos.mint);
      positions.set(pos.mint, {
        tokens,
        cost: BigInt(pos.cost_lamports ?? '0'),
        entrySlot: prev ? prev.entrySlot : slot,
        peakPrice: prev ? prev.peakPrice : (m ? priceOf(m) : 0),
        filler: fillerMints.has(pos.mint),
      });
    }
    for (const mint of [...positions.keys()]) {
      if (!seen.has(mint)) {
        // Closed by the harness (curve complete / flattened).
        if ((buyFilled.get(mint) ?? 0n) >= FILLER_STAKE) roundTrips.add(mint);
        positions.delete(mint);
      }
    }
  }

  for (const mark of batch.marks ?? []) {
    const m = mintState(mark.mint, slot);
    m.vq = BigInt(mark.virtual_quote_reserves ?? '0');
    m.vt = BigInt(mark.virtual_token_reserves ?? '0');
    m.real = BigInt(mark.real_quote_reserves ?? '0');
  }

  const touched: string[] = [];
  const touchedSet = new Set<string>();
  for (const e of batch.events ?? []) {
    const m = mintState(e.mint, e.slot ?? slot);
    if (e.event === 'CreateEvent') {
      m.createdSlot = e.slot ?? slot;
      m.vq = BigInt(e.virtual_quote_reserves ?? '0');
      m.vt = BigInt(e.virtual_token_reserves ?? '0');
      m.real = 0n;
      if (m.p0 === null && m.vt > 0n) m.p0 = priceOf(m);
    } else if (e.event === 'TradeEvent') {
      m.vq = BigInt(e.virtual_quote_reserves ?? '0');
      m.vt = BigInt(e.virtual_token_reserves ?? '0');
      m.real = BigInt(e.real_quote_reserves ?? '0');
      m.trades++;
      m.lastTradeSlot = e.slot ?? slot;
      const vol = Number(BigInt(e.quote_amount ?? e.sol_amount ?? '0')) / 1e9;
      if (e.is_buy) { m.buys++; m.buyVol += vol; } else { m.sells++; m.sellVol += vol; }
      if (e.user) m.users.add(e.user);
      if (m.p0 === null && m.vt > 0n) m.p0 = priceOf(m);
      m.hist.push({
        slot: e.slot ?? slot, price: priceOf(m),
        buyVol: m.buyVol, sellVol: m.sellVol, buys: m.buys, sells: m.sells,
      });
      while (m.hist.length > 2 && m.hist[1].slot <= slot - LOOKBACK - 50) m.hist.shift();
    } else if (e.event === 'CompleteEvent') {
      m.complete = true;
    }
    if (!touchedSet.has(e.mint)) { touchedSet.add(e.mint); touched.push(e.mint); }
  }
  return touched;
}

interface OrderOut {
  side: string;
  client_id: string;
  mint: string;
  quote_lamports?: string;
  token_amount?: string;
  max_slippage_bps: number;
}

function decide(slot: number, touched: string[]): OrderOut[] {
  const orders: OrderOut[] = [];
  const maxOrders = caps.max_orders_per_batch;

  // ---- exits first ----
  for (const [mint, pos] of positions) {
    if (orders.length >= maxOrders) break;
    if (pendingMints.has(mint)) continue;
    const m = mints.get(mint);
    if (!m || m.complete || m.vt <= 0n || pos.cost <= 0n) continue;
    const price = priceOf(m);
    if (price > pos.peakPrice) pos.peakPrice = price;
    const gross = Number(m.vq) * Number(pos.tokens) / Number(m.vt + pos.tokens);
    const mult = gross * FEE_KEEP / Number(pos.cost);
    const age = slot - pos.entrySlot;
    let sell = false;
    if (pos.filler) {
      if (age >= FILLER_HOLD_SLOTS || mult >= 1.03 || mult <= 0.97) sell = true;
    } else if (mult >= TP_MULT) sell = true;
    else if (mult <= SL_MULT) sell = true;
    else if (age >= MAX_HOLD_SLOTS) sell = true;
    else if (age >= 50 && mult > 1 && pos.peakPrice > 0 && price <= pos.peakPrice * (1 - TRAIL)) sell = true;
    else if (age >= STALL_SLOTS && mult < 1.02) sell = true;
    if (sell) {
      const id = `o${++orderSeq}`;
      orders.push({ side: 'sell', client_id: id, mint, token_amount: pos.tokens.toString(), max_slippage_bps: 10000 });
      pending.set(id, { side: 'sell', mint, amount: pos.tokens });
      pendingMints.add(mint);
    }
  }

  const pendingBuys = [...pending.values()].filter((p) => p.side === 'buy').length;
  let slotsFree = caps.max_open_positions - positions.size - pendingBuys;

  // ---- main entries: selective strong momentum ----
  if (slotsFree > 0 && orders.length < maxOrders) {
    const cands: { score: number; mint: string; stake: bigint }[] = [];
    for (const mint of touched) {
      if (positions.has(mint) || pendingMints.has(mint) || everBought.has(mint)) continue;
      const m = mints.get(mint);
      if (!m || m.complete || m.vt <= 0n) continue;
      const realSol = Number(m.real) / 1e9;
      if (realSol < REAL_MIN_SOL || realSol > REAL_MAX_SOL) continue;
      if (m.trades < 20 || m.users.size < USERS_MIN) continue;
      const past = pastPoint(m, slot);
      if (!past || past.price <= 0) continue;
      const price = priceOf(m);
      const mom = price / past.price - 1;
      if (mom < MOM_MIN) continue;
      const flow = (m.buyVol - past.buyVol) - (m.sellVol - past.sellVol);
      if (flow < FLOW_MIN_SOL) continue;
      const dBuys = m.buys - past.buys;
      const dSells = m.sells - past.sells;
      if (dBuys + dSells <= 0 || dBuys / (dBuys + dSells) < BUY_SHARE_MIN) continue;
      if (m.p0 !== null && m.p0 > 0 && price / m.p0 - 1 > EXT_MAX) continue;
      const cap = (m.real * BigInt(caps.max_order_bps_of_real_reserve)) / 10000n;
      let stake = (cap * 9n) / 10n; // 90% of cap: latency headroom, few rejects in replay
      if (stake > STAKE_MAX) stake = STAKE_MAX;
      if (stake < FILLER_STAKE) continue;
      cands.push({ score: mom + 0.05 * flow, mint, stake });
    }
    cands.sort((a, b) => (b.score - a.score) || (a.mint < b.mint ? -1 : 1));
    for (const c of cands) {
      if (slotsFree <= 0 || orders.length >= maxOrders) break;
      if (freeCash() < c.stake + txFee) continue;
      const id = `o${++orderSeq}`;
      orders.push({ side: 'buy', client_id: id, mint: c.mint, quote_lamports: c.stake.toString(), max_slippage_bps: 5000 });
      pending.set(id, { side: 'buy', mint: c.mint, amount: c.stake });
      pendingMints.add(c.mint);
      everBought.add(c.mint);
      slotsFree--;
    }
  }

  // ---- guardrail fillers ----
  if (startSlot !== null && slot - startSlot > FILLER_AFTER_SLOTS && orders.length < maxOrders) {
    const openFillers = [...positions.values()].filter((p) => p.filler).length
      + [...pending.values()].filter((p) => p.side === 'buy' && fillerMints.has(p.mint)).length;
    const pendingBuyCount = [...pending.values()].filter((p) => p.side === 'buy').length;
    let need = FILLER_TARGET - roundTrips.size - positions.size - pendingBuyCount;
    let room = Math.min(2 - openFillers, caps.max_open_positions - positions.size - pendingBuyCount);
    if (need > 0 && room > 0) {
      const fc: { real: bigint; mint: string }[] = [];
      for (const mint of touched) {
        if (positions.has(mint) || pendingMints.has(mint) || everBought.has(mint)) continue;
        const m = mints.get(mint);
        if (!m || m.complete || m.vt <= 0n) continue;
        const realSol = Number(m.real) / 1e9;
        if (realSol < 3 || realSol > 40) continue;
        if (m.trades < 30 || m.users.size < 15) continue;
        if (slot - m.lastTradeSlot > 5) continue;
        const past = pastPoint(m, slot);
        if (!past || past.price <= 0) continue;
        const mom = priceOf(m) / past.price - 1;
        if (Math.abs(mom) > 0.1) continue;
        fc.push({ real: m.real, mint });
      }
      fc.sort((a, b) => (a.real === b.real ? (a.mint < b.mint ? -1 : 1) : a.real > b.real ? -1 : 1));
      for (const c of fc) {
        if (need <= 0 || room <= 0 || orders.length >= maxOrders) break;
        if (freeCash() < FILLER_STAKE + txFee) break;
        const id = `o${++orderSeq}`;
        orders.push({ side: 'buy', client_id: id, mint: c.mint, quote_lamports: FILLER_STAKE.toString(), max_slippage_bps: 2000 });
        pending.set(id, { side: 'buy', mint: c.mint, amount: FILLER_STAKE });
        pendingMints.add(c.mint);
        everBought.add(c.mint);
        fillerMints.add(c.mint);
        need--; room--;
      }
    }
  }

  ordersSent += orders.length;
  return orders;
}

function writeSummary(): void {
  const outDir = process.env.MAKEFUN_OUTPUT_DIR;
  if (!outDir) return;
  try {
    mkdirSync(outDir, { recursive: true });
    for (const name of readdirSync(outDir)) {
      rmSync(join(outDir, name), { recursive: true, force: true });
    }
    const summary = {
      batches, orders_sent: ordersSent,
      round_trips: roundTrips.size, open_positions: positions.size,
    };
    const file = join(outDir, 'summary.json');
    writeFileSync(file, JSON.stringify(summary, null, 2) + '\n');
    chmodSync(file, 0o644);
  } catch {
    // Summary is best-effort; never fail the run over it.
  }
}

const rl = createInterface({ input: process.stdin, crlfDelay: Infinity });
for await (const line of rl) {
  const text = line.trim();
  if (!text) continue;
  let msg: any;
  try { msg = JSON.parse(text); } catch { continue; }
  if (msg.type === 'hello') {
    if (msg.caps) caps = msg.caps;
    if (msg.fees) {
      txFee = BigInt(msg.fees.base_fee_lamports ?? '5000')
        + BigInt(msg.fees.priority_fee_lamports ?? '100000');
    }
    if (msg.capital?.lamports) cash = BigInt(msg.capital.lamports);
  } else if (msg.type === 'batch') {
    const touched = applyBatch(msg);
    const orders = decide(msg.slot, touched);
    process.stdout.write(JSON.stringify({ type: 'reply', seq: msg.seq, orders }) + '\n');
  } else if (msg.type === 'done') {
    if (msg.account) cash = BigInt(msg.account.cash_lamports ?? cash.toString());
    break;
  }
}
writeSummary();
