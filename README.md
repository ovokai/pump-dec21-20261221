# Pump.fun 6H Paper Sprint (Dec 21) — selective strong-momentum bot

[![Competition](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-21-e01d521a.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-21-e01d521a)
[![Rank](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-21-e01d521a/ovokai/pump-dec21-20261221/rank.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-21-e01d521a)
[![Reward](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-21-e01d521a/ovokai/pump-dec21-20261221/reward.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-21-e01d521a)

Deterministic paper-trading bot for make.fun's `pumpfun-replay` template
(`agent-fun/replay/v2`, ranked by `net_pnl`). It reads hello/batch/done JSON
lines on stdin and answers each batch with one reply line of orders on stdout.
Zero dependencies; runs as `node main.ts` on Node 22.

Strategy (from local replay backtests on the kit dev window; broad momentum
and early-inflow variants both lost to fees, selective strong momentum was
positive — past dev-window results are not a live forecast):

- Main trades only on coins already up >=120% over 150 slots with >=5 SOL net
  buy flow, >=20 distinct traders, 5–60 SOL real reserve, buy share >=55%.
  Stake is 90% of the 1%-of-reserve order cap, up to 0.2 SOL.
- Exits: +100% take profit, -10% stop loss, 25% trailing stop in profit,
  600-slot stall exit, 3000-slot time stop.
- After 15000 slots, 0.01 SOL guardrail round trips on liquid, price-stable
  coins top the count up to 22 coins (ranking bar is 20), exited in ~20 slots.
