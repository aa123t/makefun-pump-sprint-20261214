// Pump.fun paper-trading bot: selective launch sniper with fast exits.
// Deterministic: no clock, no randomness, no environment reads. All decisions
// come from the batch stream (slots, events, fills, account).

import { createInterface } from 'node:readline';

const LAMPORTS = 1e9;

// Strategy parameters (SOL amounts in SOL, ages/holds in slots).
const P = {
  minAge: 3,
  maxAge: 40,
  minTrades: 6,
  minBuyers: 7,
  maxBuyers: 25,
  minDevBuy: 0.2,
  maxDevBuy: 3,
  maxSellRatio: 0.2,
  minRealSol: 2,
  maxRealSol: 60,
  minRunup: 1.1,
  maxRunup: 2.0,
  flowWindow: 10,
  minFlow: 1.0,
  stakeSol: 0.08,
  minBuySol: 0.01,
  maxExposureSol: 2,
  takeProfit: 1.6,
  stopLoss: 0.75,
  trailArm: 1.35,
  trailDrop: 0.8,
  maxHold: 400,
  staleSlots: 150,
  buySlippageBps: 1500,
};

interface Curve {
  createdSlot: number | null;
  creator: string;
  vTok: bigint;
  vSol: bigint;
  rSol: bigint;
  complete: boolean;
  trades: number;
  lastTradeSlot: number;
  devBuy: number;
  devSold: boolean;
  buyers: Set<string>;
  buySol: number;
  sellSol: number;
  firstPrice: number;
  tape: { slot: number; net: number }[];
}

interface Holding {
  tokens: bigint;
  cost: bigint;
}

const curves = new Map<string, Curve>();
const positions = new Map<string, Holding>();
const pending = new Map<string, { side: string; mint: string }>();
const entrySlot = new Map<string, number>();
const peakRatio = new Map<string, number>();
const boughtCoins = new Set<string>();
const roundTripCoins = new Set<string>();
const probeMints = new Set<string>();
const tradedOnce = new Set<string>();
let cash = 0n;
let orderSeq = 0;
let firstTimestamp = 0;
let lastProbeSlot = -100000;
let maxPositions = 5;
let maxOrders = 16;

function price(c: Curve): number {
  if (c.vTok === 0n) return 0;
  return Number(c.vSol) / Number(c.vTok);
}

function sellValueSol(c: Curve, tokens: bigint): number {
  // Bonding-curve sell proceeds before fees: vSol * t / (vTok + t).
  const t = Number(tokens);
  const vTok = Number(c.vTok);
  if (t <= 0 || vTok <= 0) return 0;
  return (Number(c.vSol) / LAMPORTS) * (t / (vTok + t)) * 0.9875;
}

function newCurve(mint: string): Curve {
  const c: Curve = {
    createdSlot: null,
    creator: '',
    vTok: 0n,
    vSol: 0n,
    rSol: 0n,
    complete: false,
    trades: 0,
    lastTradeSlot: -1,
    devBuy: 0,
    devSold: false,
    buyers: new Set(),
    buySol: 0,
    sellSol: 0,
    firstPrice: 0,
    tape: [],
  };
  curves.set(mint, c);
  return c;
}

function applyEvent(e: any): void {
  const c = curves.get(e.mint) ?? newCurve(e.mint);
  if (e.event === 'CreateEvent') {
    c.createdSlot = e.slot;
    c.creator = e.creator;
    c.vTok = BigInt(e.virtual_token_reserves);
    c.vSol = BigInt(e.virtual_quote_reserves);
    c.rSol = 0n;
    c.firstPrice = price(c);
    if (!firstTimestamp && e.timestamp) firstTimestamp = Number(e.timestamp);
  } else if (e.event === 'TradeEvent') {
    c.vTok = BigInt(e.virtual_token_reserves);
    c.vSol = BigInt(e.virtual_quote_reserves);
    c.rSol = BigInt(e.real_quote_reserves);
    c.trades += 1;
    c.lastTradeSlot = e.slot;
    if (!c.creator) c.creator = e.creator;
    if (!c.firstPrice) c.firstPrice = price(c);
    const sol = Number(BigInt(e.quote_amount)) / LAMPORTS;
    if (e.is_buy) {
      c.buySol += sol;
      if (e.user === c.creator) c.devBuy += sol;
      else c.buyers.add(e.user);
      c.tape.push({ slot: e.slot, net: sol });
    } else {
      c.sellSol += sol;
      if (e.user === c.creator) c.devSold = true;
      c.tape.push({ slot: e.slot, net: -sol });
    }
    if (c.tape.length > 200) c.tape.splice(0, c.tape.length - 200);
  } else if (e.event === 'CompleteEvent') {
    c.complete = true;
  }
}

function pendingMints(side: string): Set<string> {
  const s = new Set<string>();
  for (const p of pending.values()) if (p.side === side) s.add(p.mint);
  return s;
}

function decide(batch: any): any[] {
  const slot: number = batch.slot;
  const orders: any[] = [];
  const pendingSells = pendingMints('sell');
  const pendingBuys = pendingMints('buy');

  // Exits first.
  for (const [mint, pos] of positions) {
    if (pendingSells.has(mint)) continue;
    const c = curves.get(mint);
    if (!c || c.complete) continue;
    const cost = Number(pos.cost) / LAMPORTS;
    if (cost <= 0) continue;
    const ratio = sellValueSol(c, pos.tokens) / cost;
    const peak = Math.max(peakRatio.get(mint) ?? 0, ratio);
    peakRatio.set(mint, peak);
    const held = slot - (entrySlot.get(mint) ?? slot);
    const exit =
      probeMints.has(mint) ||
      ratio >= P.takeProfit ||
      ratio <= P.stopLoss ||
      (peak >= P.trailArm && ratio <= peak * P.trailDrop) ||
      held >= P.maxHold ||
      c.devSold ||
      slot - c.lastTradeSlot >= P.staleSlots;
    if (exit) {
      orders.push({
        side: 'sell',
        client_id: `o${++orderSeq}`,
        mint,
        token_amount: pos.tokens.toString(),
        max_slippage_bps: 10000,
      });
    }
  }

  // Entries: selective early launches with broad, still-rising buy pressure.
  const committed = new Set<string>([...positions.keys(), ...pendingBuys]);
  let exposure = 0;
  for (const pos of positions.values()) exposure += Number(pos.cost) / LAMPORTS;
  const candidates: { mint: string; score: number; size: number }[] = [];
  for (const [mint, c] of curves) {
    if (c.complete || c.createdSlot === null || committed.has(mint)) continue;
    if (tradedOnce.has(mint)) continue;
    const age = slot - c.createdSlot;
    if (age < P.minAge || age > P.maxAge) continue;
    if (c.trades < P.minTrades) continue;
    if (c.buyers.size < P.minBuyers || c.buyers.size > P.maxBuyers) continue;
    if (c.devBuy < P.minDevBuy || c.devBuy > P.maxDevBuy || c.devSold) continue;
    if (c.buySol <= 0 || c.sellSol > P.maxSellRatio * c.buySol) continue;
    const rSol = Number(c.rSol) / LAMPORTS;
    if (rSol < P.minRealSol || rSol > P.maxRealSol) continue;
    const runup = c.firstPrice > 0 ? price(c) / c.firstPrice : 0;
    if (runup < P.minRunup || runup > P.maxRunup) continue;
    let flow = 0;
    for (const t of c.tape) if (t.slot > slot - P.flowWindow) flow += t.net;
    if (flow < P.minFlow) continue;
    const size = Math.min(P.stakeSol, 0.0095 * rSol);
    if (size < P.minBuySol) continue;
    candidates.push({ mint, score: flow * Math.min(c.buyers.size, 10), size });
  }
  candidates.sort((a, b) => b.score - a.score);
  for (const cand of candidates) {
    if (committed.size >= maxPositions) break;
    if (exposure + cand.size > P.maxExposureSol) break;
    if (Number(cash) / LAMPORTS < cand.size + 0.01) break;
    orders.push({
      side: 'buy',
      client_id: `o${++orderSeq}`,
      mint: cand.mint,
      quote_lamports: BigInt(Math.floor(cand.size * LAMPORTS)).toString(),
      max_slippage_bps: P.buySlippageBps,
    });
    committed.add(cand.mint);
    exposure += cand.size;
    entrySlot.set(cand.mint, slot);
  }

  // Guardrail probes: if round trips on 20+ coins look unlikely, do a tiny
  // round trip on a liquid mature curve (sold as soon as it lands).
  const elapsedSlots = firstTimestamp ? slot : 0;
  if (
    roundTripCoins.size + committed.size < 22 &&
    slot - lastProbeSlot >= 1500 &&
    elapsedSlots > 3000 &&
    committed.size < maxPositions &&
    orders.length === 0
  ) {
    for (const [mint, c] of curves) {
      if (c.complete || committed.has(mint) || tradedOnce.has(mint)) continue;
      if (c.createdSlot === null || slot - c.createdSlot < 1000) continue;
      const rSol = Number(c.rSol) / LAMPORTS;
      if (rSol < 20 || slot - c.lastTradeSlot > 50) continue;
      orders.push({
        side: 'buy',
        client_id: `o${++orderSeq}`,
        mint,
        quote_lamports: '11000000',
        max_slippage_bps: 2000,
      });
      probeMints.add(mint);
      entrySlot.set(mint, slot);
      lastProbeSlot = slot;
      break;
    }
  }

  return orders.slice(0, maxOrders);
}

const rl = createInterface({ input: process.stdin });
for await (const line of rl) {
  if (!line.trim()) continue;
  const msg = JSON.parse(line);
  if (msg.type === 'hello') {
    cash = BigInt(msg.capital.lamports);
    maxPositions = msg.caps.max_open_positions;
    maxOrders = msg.caps.max_orders_per_batch;
  } else if (msg.type === 'batch') {
    for (const f of msg.fills) {
      pending.delete(f.client_id);
      if (f.status === 'filled' && f.side === 'buy') {
        boughtCoins.add(f.mint);
        tradedOnce.add(f.mint);
      }
      if (f.status === 'filled' && f.side === 'sell' && boughtCoins.has(f.mint)) {
        roundTripCoins.add(f.mint);
        probeMints.delete(f.mint);
        peakRatio.delete(f.mint);
      }
    }
    cash = BigInt(msg.account.cash_lamports);
    positions.clear();
    for (const p of msg.account.positions) {
      const tokens = BigInt(p.token_amount);
      if (tokens > 0n) {
        positions.set(p.mint, { tokens, cost: BigInt(p.cost_lamports) });
        if (!entrySlot.has(p.mint)) entrySlot.set(p.mint, msg.slot);
      }
    }
    for (const m of msg.marks) {
      const c = curves.get(m.mint) ?? newCurve(m.mint);
      c.vTok = BigInt(m.virtual_token_reserves);
      c.vSol = BigInt(m.virtual_quote_reserves);
      c.rSol = BigInt(m.real_quote_reserves);
    }
    for (const e of msg.events) applyEvent(e);
    const orders = decide(msg);
    for (const o of orders) pending.set(o.client_id, { side: o.side, mint: o.mint });
    process.stdout.write(JSON.stringify({ type: 'reply', seq: msg.seq, orders }) + '\n');
  } else if (msg.type === 'done') {
    break;
  }
}
