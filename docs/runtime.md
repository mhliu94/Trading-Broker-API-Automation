# Kafka runtime and recovery

The worker uses the GigaMoney/Zhuorui command and snapshot workflows for US stocks only while retaining each broker's actual API capabilities. It does not start an emulator, install a service, or place a verification trade during setup.

## Run and control

Start one logical worker per configured broker account:

```bash
.venv/bin/python alpaca/consume.py --config config.json --execute
```

The local account operation lock serializes CLI and worker commands. Longbridge, Robinhood, Alpaca, TradeStation and Webull use independent clients for holdings and order reads. TradeStation readers share one synchronized OAuth refresh token. A separate runner lock guards the account listener. Keep one executor and preserve both databases for each account.

Pre-action delay logic remains configurable through `action_delay_seconds`, but all new account examples default to **0 seconds**. A nonzero override waits under the account operation lock; a fresh timestamp check runs afterwards before dispatch. Broker rate limiting and FOK/IOC cancellation windows are separate settings.

The worker handles `MARKET_ORDER`, `LIMIT_ORDER`, `LIMIT_ORDER_IOC`, `LIMIT_ORDER_FOK`, `CANCEL_ORDER`, `CANCEL_OPEN_ORDERS`, `SET_TRADING_ENABLED`, positions, today's orders, capabilities, tradability and borrow availability. It recognizes the legacy `ts` timestamp and boolean `cancel_unfilled` flag.

`SET_TRADING_ENABLED` changes durable runtime state. Disabling blocks new submissions but permits reads and cancellations. Remote enable cannot override a locally disabled `trading_enabled` setting. Use a new command ID for each intended state transition; replaying an older enable cannot undo a later disable.

```bash
.venv/bin/python alpaca/set_trading_enabled.py --id disable-001 --enabled false --execute
.venv/bin/python alpaca/cancel_order.py --id cancel-001 --order-id EXACT_BROKER_ID --execute
.venv/bin/python alpaca/cancel_open_orders.py --id cancel-all-001 --execute
.venv/bin/python tools/runner_control.py status --broker alpaca
.venv/bin/python tools/runner_control.py stop --broker alpaca
```

For an account-specific configuration, pass the same `--config` to the worker, `tools/journal.py` and `tools/runner_control.py`. A relative `state_dir` belongs to the directory containing that config. An explicit `--journal` takes precedence for the worker and journal tool. Use `--state-dir` with the control tool when managing a custom directory with the standard broker filenames.

SIGINT, SIGTERM and the stop-file control request shutdown after the current operation. A stop request does not cancel broker orders. Health records show the last result/refresh and whether authentication or reconciliation is required. Linux status checks compare process-start identity, avoiding a recycled PID; other platforms explicitly report when that live-process check is unavailable. Custom status/stop paths can be set in Kafka configuration; the helper's default paths use `.state/<broker>.*`.

For direct broker adapters, cancel-all discovery finishes before any cancellation writes. Discovery failures reject only that command with `requests_sent:0` and `submission_outcome:not_submitted`; they do not create an unknown journal entry or stop the listener. Authentication failures still stop intake, and uncertain writes still require reconciliation. Zhuorui's upstream combined cancellation operation retains its own outcome handling. Unknown entries from older versions require evidence-based review; a code upgrade alone does not resolve them.

## Account and order reporting

With `kafka.publish_snapshots:true`, holdings refresh at startup and every `kafka.snapshot_interval_seconds` (default 30). For the five additional adapters, `brokers.<name>.order_poll_seconds` sets a separate order-poll interval (default 1). Slow reads coalesce missed ticks. An observed fill updates the projected position between holdings checkpoints. Verified tickets carry their source command ID. Manual tickets keep their broker identity. Proven local rejections publish a zero-fill terminal record keyed by the command’s synthetic rejection ID. [Account updates](account-deltas.md)

Bitget enables independent monitoring by default at a 1,200 ms interval; an explicit
`brokers.bitget.monitor.enabled:false` opts into the legacy snapshot loop.
The default replaces its periodic/post-action snapshot loop with order, account, and
reconciliation workers, a shared Stock+ request budget, and JSON latency logs.
Frequent polls request nonterminal orders, with exact-ID checks to confirm final
states and slower broad reconciliation to catch orders completed between polls.
Order updates are published only when new or changed, including across restarts,
without waiting for account queries. Failed Kafka deliveries still retry. See
[Bitget monitoring](../bitget/README.md#order-monitoring-and-latency-statistics)
for defaults, quota limits, latency definitions, and the statistics command.

Output topics must already exist. The worker verifies them before sending; it does not provision topics. `result_topic`, when configured, must be separate from the command/account/order topics. Live and preview consumer groups remain distinct. Preview mode does not publish account/order data or call brokers.

Order snapshots follow KTrader v1: exact string broker IDs, immutable creation times, cumulative fills, distinct lifecycle states, and actual average execution prices. Broker acknowledgement is never treated as a fill. External/manual orders and today's completed orders are included. One record's mapping failure does not discard valid siblings; broker-wide read failures remain explicit. Multi-leg orders that cannot be represented by the single-symbol schema are reported as mapping errors while the raw `orders_today.py` query remains available.

Order delivery uses a separate SQLite outbox. It saves the full payload and sequence before sending and retries the same pending payload after a delivery failure or restart. The six direct adapters publish changes across restarts. The running reporter follows carried working orders across New York midnight and retries eligible pending deliveries. For the five additional adapters, a missing working ticket gets an exact detail lookup, rotating through missing tickets on successive polls. Only broker evidence closes a ticket. A lower cumulative fill or stale working state after a terminal update is discarded.

The reference account consumer requires numeric cash. Account mappings preserve broker meaning:

- Alpaca and TradeStation use reported cash balances.
- Longbridge reports available native-currency cash with an explicit basis, preserving the broker's reported consolidated totals separately.
- Webull uses per-currency cash balances.
- Bitget Stock+ uses native USD cashInfos.availableCash for displayed cash and available cash, with stock share positions.
- Robinhood Trading MCP uses reported portfolio cash (including any early access) and retains buying power separately. It no longer uses the crypto buying-power proxy.
- Zhuorui reuses the verified snapshot mappings from the pinned external runtime and verifies account bindings before publication.

Unknown cost basis remains null; a broker's negative diluted position cost remains signed. Available position quantities use the consumer's `available_qty` field. Money/fills are validated, not filled in with invented prices or quantities.

## Native FOK and optional timed cancellation

The six direct adapters default to `ioc_policy:"timed_cancel"`. The runtime submits an eligible order as DAY and targets cancellation of its remainder after `ioc_cancel_after_seconds` (default 1) from the first verified ticket. A matching broker observation can establish its identity while the placement reply is outstanding. The submitter and observer share one durable cancellation claim. Partial fills remain effective, and broker or network latency can delay cancellation. Set `ioc_policy:"native"` to request native IOC where supported.

Native FOK is the default and uses only combinations supported by the broker. For the six direct API adapters, setting `fok_policy:"timed_cancel"` explicitly enables the reference-style limit-then-cancel workflow for FOK commands. An offline preview shows the actual submitted DAY/GTC request, `native_fok:false`, and `partial_fills_possible:true`. Zhuorui continues to use its own `allow_timed_cancel_fok` option and upstream journal.

The timer targets `cancel_after_seconds` from submission dispatch (default one second). Network/durable-state latency can miss the target. The workflow persists intent before submission, saves only an unambiguous accepted broker reference, then validates that exact account/ticket before cancellation. It never selects an order using only symbol, quantity or timing. It queries terminal state after a cancellation acknowledgement. An acknowledged but still-open order remains unresolved.

A crash/timeout after possible cancellation dispatch causes read-only recovery, not another cancellation write. A confirmed order with a never-attempted cancellation may be canceled on recovery. Unknown submissions without a confirmed reference are never resubmitted or guessed. LULD reopening intent disallows timed cancellation because that policy cannot wait for the intended auction.

```bash
# Preview recovery; no broker operation:
.venv/bin/python alpaca/recover_cancellations.py --config config.json
# Recover existing known work; never creates a new order:
.venv/bin/python alpaca/recover_cancellations.py --config config.json --execute
```

Live worker startup recovers known timed orders before intake. Durable terminal evidence also resolves a command left pending between journal commits. An unresolved action blocks new placements. All six direct adapters keep reporting and handling queries and cancellation controls while they reconcile. They check after successive waits of 10, 20 and 40 seconds. For the five additional adapters, an ordinary placement with a lost reply can be linked to a unique broker-reported client reference with matching ticket fields. An uncertain cancellation requires terminal evidence for every attempted ticket with an unresolved outcome. After the third unsuccessful check, health reports `retry_exhausted:true` and the journal retains the action for review. Authentication failures stop intake.

## Uncertain outcomes and credentials

`tools/journal.py --broker alpaca` lists uncertain command records and pending timed cancellations. Verify the exact account, broker/client order ID and outcome using broker evidence before recording reconciliation:

```bash
.venv/bin/python tools/journal.py --broker alpaca --command-id original-command \
  --outcome canceled --broker-order-id EXACT_BROKER_ID \
  --evidence 'Reviewed broker order detail showing this exact ID canceled' --execute
```

The tool records the operator’s reviewed evidence. With `--execute`, recording `found` for a previously unidentified IOC starts the exact-ticket cancellation workflow. Recovery verifies the ticket before sending its first cancellation and retains any prior uncertain cancellation for reconciliation.

Bitget records an authentication refusal that proves no placement was accepted as a final rejection. The listener stages order-status feedback and commits the input before stopping for credential repair. Redelivery returns the recorded rejection. Other adapters can release a reservation on a proven pre-acceptance authentication refusal and leave the input uncommitted for credential repair. Timeouts, server failures, or authentication problems after an accepted submission never receive this retry permission. They remain unresolved. Snapshots also stop intake on authentication failures rather than presenting stale account data as current.

## Deployment boundary

No worker is launched by this deliverable. Cancellation discovers and verifies stock records before sending individual requests; an account-wide delete that could touch other assets is not used. Instrument metadata, when unavailable, prevents claiming complete classification.

A service can execute the same `consume.py --execute` command with a private config/environment and preserved state directory. Use graceful shutdown and restart only after checking authentication/reconciliation status. Source-backed tests cover these control, transport and recovery contracts, but authenticated broker permissions, fills and auction participation still require the actual account setup.
