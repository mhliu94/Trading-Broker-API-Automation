"""Nextgen wire commands through the five additional stock adapters, using offline broker replies."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
from pathlib import Path
from threading import Event
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from common.cli import main
from common.config import account_journal, load_config
from common.errors import AuthenticationError, BrokerError, OutcomeUnknown
from common.feedback import CommandFeedback
from common.publication import SnapshotPublisher
from common.reporting import RuntimeSnapshots
from common.runner import Runner
from common.snapshots import collect_account
from common.timed_cancel import remember_ioc_ticket, verified_ioc_ids


NAMES = {"alpaca": "Alpaca", "longbridge": "Longbridge", "robinhood": "Robinhood",
         "tradestation": "TradeStation", "webull": "Webull"}
TICKET = "0009007199254740993"


def config():
    return {"journal_account": "fixture-paper", "trading_enabled": True,
            "account_id": "native", "account_number": "native", "query_interval": 0,
            "routing": {"account_id": "NEXTGEN-A", "account_num_id": 81}}


def limit(broker, **fields):
    return {"type": "LIMIT_ORDER", "account_id": "NEXTGEN-A", "broker": NAMES[broker],
            "command_id": "parent-child-1", "symbol": "BRK.B", "side": "BUY",
            "qty_shares": 3, "limit_price": "130.25", **fields}


def stock_order(broker, ticket=TICKET, *, reference=None, symbol="BRK.B", filled=1, stamp=None):
    stamp = stamp or datetime.now(timezone.utc).isoformat()
    if broker == "alpaca":
        return {"id": ticket, "symbol": symbol, "asset_class": "us_equity", "side": "buy", "type": "limit",
                "submitted_at": stamp, "status": "partially_filled", "qty": "3", "filled_qty": str(filled),
                "limit_price": "130.25", "filled_avg_price": "130", "client_order_id": reference}
    if broker == "longbridge":
        return {"order_id": ticket, "symbol": symbol + ".US", "side": "Buy", "order_type": "LO",
                "submitted_at": stamp, "status": "PartialFilledStatus", "quantity": "3", "executed_quantity": str(filled),
                "price": "130.25", "executed_price": "130", "remark": "cmd:" + reference if reference else ""}
    if broker == "robinhood":
        return {"id": ticket, "symbol": symbol, "account_number": "native", "side": "buy", "type": "limit",
                "created_at": stamp, "state": "partially_filled", "quantity": "3", "cumulative_quantity": str(filled),
                "price": "130.25", "average_price": "130", "ref_id": reference}
    if broker == "tradestation":
        return {"OrderID": ticket, "AccountID": "native", "OrderType": "Limit", "OpenedDateTime": stamp,
                "Status": "FPR", "Legs": [{"AssetType": "STOCK", "Symbol": symbol, "BuyOrSell": "Buy",
                                           "QuantityOrdered": "3", "ExecQuantity": str(filled)}],
                "LimitPrice": "130.25", "FilledPrice": "130", "OrderConfirmID": reference}
    return {"order_id": ticket, "symbol": symbol, "market": "US", "instrument_type": "EQUITY", "side": "BUY",
            "order_type": "LIMIT", "place_time_at": stamp, "status": "PARTIAL_FILLED", "total_quantity": "3",
            "filled_quantity": str(filled), "limit_price": "130.25", "filled_price": "130", "client_order_id": reference}


def acknowledgement(broker):
    if broker == "tradestation":
        return {"Orders": [{"OrderID": TICKET}]}
    return {"id" if broker in {"alpaca", "robinhood"} else "order_id": TICKET}


@pytest.mark.parametrize("broker", NAMES)
def test_account_routing_and_offline_order_plans(broker):
    runner = Runner(broker, config())
    raw = limit(broker, account_num_id=81, extended_hours=False)
    assert runner.process(raw, require_account=True)["requests_sent"] == 0
    assert runner.process({**raw, "account_num_id": 82}, require_account=True)["status"] == "ignored"
    assert runner.process({**raw, "account_id": "NEXTGEN-B"}, require_account=True)["status"] == "ignored"
    ioc = runner.process({**raw, "type": "LIMIT_ORDER_IOC", "time_in_force": "IOC", "cancel_unfilled": True})
    assert ioc["execution_plan"]["cancel_after_seconds"] == 1 and ioc["execution_plan"]["partial_fills_possible"]
    for delay in (0, 4000, 5317, 6000):
        command = {**raw, "type": "LIMIT_ORDER_IOC", "time_in_force": "IOC",
                   "cancel_unfilled": True, "ioc_cancel_after_ms": delay}
        plan = runner.process(command, require_account=True)["execution_plan"]
        assert plan["cancel_after_seconds"] == delay / 1000
        assert "ioc_cancel_after_ms" not in plan["request"]


@pytest.mark.parametrize("broker", NAMES)
def test_reporter_links_acknowledged_tickets_after_restart_and_keeps_manual_orders(broker, tmp_path):
    path = tmp_path / "commands.sqlite3"
    first = Runner(broker, config(), True, path)
    first.adapter.place_order = Mock(return_value=acknowledgement(broker))
    raw = limit(broker)
    try:
        assert first.process(raw, require_account=True)["status"] == "submitted"
    finally:
        first.close()
    worker = Runner(broker, config(), True, path)
    producer = Mock()
    producer.send.return_value.get.return_value = SimpleNamespace(partition=0, offset=4)
    publisher = SnapshotPublisher(tmp_path / "outbox", config()["routing"], producer, republish_on_restart=False)
    reporter = RuntimeSnapshots(worker, publisher)
    stamp = datetime.now(timezone.utc).isoformat()
    # Even an observation which omits the native client reference can be joined to the saved ACK.
    worker.adapter.orders_today = Mock(return_value=[
        stock_order(broker, stamp=stamp), stock_order(broker, "manual", stamp=stamp)])
    reporter._older_orders = Mock(return_value=[])
    try:
        assert worker.process(raw)["duplicate"]
        result = reporter._refresh("order_poll", account_read=False)
        assert result["errors"] == [] and result["order_publication"]["delivered"] == 2
        snapshots = {s["order_id"]: s for s in publisher.known_orders()}
        assert snapshots[TICKET]["command_id"] == raw["command_id"]
        assert snapshots[TICKET]["filled_quantity"] == 1
        assert "command_id" not in snapshots["manual"]
        assert reporter._refresh("order_poll", account_read=False)["order_publication"]["delivered"] == 0
    finally:
        worker.close()
        publisher.close()


@pytest.mark.parametrize("broker", NAMES)
def test_lost_placement_reply_requires_unique_native_reference_and_matching_ticket(broker, tmp_path):
    worker = Runner(broker, config(), True, tmp_path / "commands.sqlite3")
    worker.adapter.place_order = Mock(side_effect=OutcomeUnknown("lost response"))
    raw = limit(broker)
    try:
        assert worker.process(raw)["status"] == "unknown"
        reference = worker.adapter.correlation(raw["command_id"])
        correct = stock_order(broker, reference=reference)
        for rows in ([stock_order(broker, "manual")], [stock_order(broker, reference=reference, symbol="IBM")],
                     [correct, stock_order(broker, "second", reference=reference)]):
            worker.adapter.orders_today = Mock(return_value=rows)
            assert worker.reconcile_pending()["status"] == "pending"
            assert not worker.trading_enabled()
        worker.adapter.orders_today.return_value = [correct]
        assert worker.reconcile_pending()["status"] == "ok"
        assert worker.trading_enabled()
        duplicate = worker.process(raw)
        assert duplicate["broker_order_id"] == TICKET and duplicate["duplicate"]
        worker.adapter.place_order.assert_called_once()
    finally:
        worker.close()


@pytest.mark.parametrize("broker", NAMES)
def test_scoped_cancel_uses_native_stock_row_and_only_the_selected_ticket(broker, tmp_path):
    worker = Runner(broker, config(), True, tmp_path / "commands.sqlite3")
    adapter = worker.adapter
    target, other = stock_order(broker, reference="child-1"), stock_order(broker, "manual", symbol="IBM", reference="child-2")
    if broker == "alpaca":
        adapter._http = Mock()
        adapter.http.request.side_effect = [[target, other], None]
    elif broker == "longbridge":
        adapter._request = Mock(side_effect=[{"orders": [target, other]}, {"orders": []}, {}])
    elif broker == "robinhood":
        adapter.open_stock_orders = Mock(return_value=[{**row, "order_id": row["id"]} for row in [target, other]])
        adapter.cancel_stock_order = Mock(return_value={"order_id": TICKET})
    elif broker == "tradestation":
        adapter._orders = Mock(return_value=[target, other])
        adapter._request = Mock(return_value={"OrderID": TICKET})
    else:
        adapter._pages = Mock(return_value=[{"account_id": "native", "orders": [target, other]}])
        adapter._trade = Mock()
        adapter._call = Mock(return_value={"order_id": TICKET, "client_order_id": "child-1"})
    try:
        cmd = {"type": "CANCEL_OPEN_ORDERS", "broker": NAMES[broker], "account_id": "NEXTGEN-A",
               "command_id": "cancel-symbol", "symbol": "brk.b.us"}
        assert worker.process({**cmd, "account_id": "NEXTGEN-B"}, require_account=True)["status"] == "ignored"
        result = worker.process(cmd, require_account=True)
        assert result["status"] == "cancel_requested"
        assert [r["order_id"] for r in result["data"]["requests"]] == [TICKET]
        assert not result["data"]["cancellation_confirmed"]
        assert worker.process(cmd)["duplicate"]
        if broker == "webull":
            assert adapter._call.call_args.kwargs["client_order_id"] == "child-1"
        if broker == "tradestation":
            adapter._request.assert_called_once_with("DELETE", "/orderexecution/orders/" + TICKET)
    finally:
        worker.close()


def test_robinhood_review_refusal_emits_rejection_without_blocking_the_next_order(tmp_path):
    worker = Runner("robinhood", config(), True, tmp_path / "commands.sqlite3")
    adapter = worker.adapter
    adapter._account_record = Mock()
    adapter.tradability = Mock(return_value={"buy_tradable": True})
    adapter._call_tool = Mock(return_value={"order_checks": {"warning": True}})
    try:
        result = worker.process(limit("robinhood", type="LIMIT_ORDER_IOC"))
        assert result["requests_sent"] == 0 and result["submission_outcome"] == "not_submitted"
        assert worker.trading_enabled() and not worker.unresolved_timed()
        feedback = CommandFeedback(worker)
        feedback.refresh()
        rejected, = feedback.rejections()
        assert rejected["command_id"] == result["id"] and rejected["status"] == "REJECTED"
        assert [call.args[0] for call in adapter._call_tool.call_args_list] == ["review_equity_order"]
    finally:
        worker.close()


def test_account_templates_use_separate_state_and_support_scoped_cli_preview(tmp_path, capsys):
    example = Path(__file__).resolve().parents[1] / "config.example.json"
    for account in ("first", "second"):
        cfg = tmp_path / account / "config.json"
        cfg.parent.mkdir()
        cfg.write_bytes(example.read_bytes())
        for broker in NAMES:
            _, selected = load_config(cfg, broker)
            assert selected["trading_enabled"] is False and not selected["routing"]["account_id"]
            assert account_journal(broker, selected, cfg) == cfg.parent / ".state" / (broker + ".sqlite3")
            assert main(broker, "cancel_open_orders", ["--config", str(cfg), "--symbol", "BRK.B",
                                                       "--id", "preview"]) == 0
            plan = json.loads(capsys.readouterr().out)
            assert plan["status"] == "dry_run" and plan["request"]["symbol"].removesuffix(".US") == "BRK.B"
        assert not (cfg.parent / ".state").exists()


@pytest.mark.parametrize("broker", NAMES)
def test_listener_saves_addressed_preflight_rejection_before_committing(broker, tmp_path, monkeypatch):
    import kafka
    from common.consumer import consume

    worker = Runner(broker, config(), True, tmp_path / "commands.sqlite3")
    worker.adapter.place_order = Mock(side_effect=AssertionError("Unexpected placement"))
    stale = limit(broker, ts="2000-01-01T12:00:00Z")
    foreign = {**stale, "account_id": "NEXTGEN-B", "command_id": "unrelated"}
    consumer = Mock()
    def packet(offset, raw):
        return {0: [SimpleNamespace(topic="trading-commands", partition=0, offset=offset,
                                    timestamp=int(datetime.now(timezone.utc).timestamp() * 1000),
                                    value=json.dumps(raw).encode())]}
    consumer.poll.side_effect = [packet(0, foreign), packet(1, stale)]
    journal_counts = []
    def committed(_):
        feedback = CommandFeedback(worker)
        feedback.refresh()
        journal_counts.append([row["command_id"] for row in feedback.rejections()])
    consumer.commit.side_effect = committed
    monkeypatch.setattr(kafka, "KafkaConsumer", Mock(return_value=consumer))
    try:
        consume(worker, {"kafka": {"publish_snapshots": False}}, max_messages=2)
        assert journal_counts == [[], [stale["command_id"]]]
        assert worker.process(stale)["duplicate"]
        worker.adapter.place_order.assert_not_called()
    finally:
        worker.close()


def test_independent_order_poll_cancels_longbridge_ioc_while_placement_reply_is_blocked(tmp_path, monkeypatch):
    from common.registry import adapter_for

    cfg = {**config(), "order_poll_seconds": 0.02, "ioc_cancel_after_seconds": 0.04,
           "cancel_confirmation_delays_seconds": [0]}
    path = tmp_path / "commands.sqlite3"
    placed, canceled = Event(), Event()
    writes, errors = [], []
    raw = limit("longbridge", type="LIMIT_ORDER_IOC")
    stamp = datetime.now(timezone.utc).isoformat()

    def client():
        adapter = adapter_for("longbridge", cfg)
        def observed():
            row = stock_order("longbridge", reference=adapter.correlation(raw["command_id"]), stamp=stamp)
            return {**row, "status": "PartialWithdrawal" if canceled.is_set() else "PartialFilledStatus"}
        def request(method, route, body=None):
            if method == "post":
                writes.append(("place", body["client_request_id"]))
                placed.set()
                assert canceled.wait(4), "The reader must drive the verified ticket before the placement reply"
                return {"order_id": TICKET}
            if method == "delete":
                assert route == "/v1/trade/order?order_id=" + TICKET
                writes.append(("cancel", TICKET))
                canceled.set()
                return {}
            assert method == "get" and route == "/v1/trade/order?order_id=" + TICKET
            return observed()
        adapter._request = request
        adapter.orders_today = lambda *_: [observed()] if placed.is_set() else []
        return adapter

    listener = Runner("longbridge", cfg, True, path)
    monkeypatch.setattr("common.reporting.adapter_for", lambda *_: client())
    monkeypatch.setattr("common.reporting.collect_account", lambda *_: {"cash": 50, "positions": []})
    publisher = Mock()
    publisher.known_orders.return_value = []
    publisher.publish_orders.return_value = {"failed": 0}
    reporter = RuntimeSnapshots(listener, publisher)
    reporter._older_orders = Mock(return_value=[])
    def submit():
        runner = Runner("longbridge", cfg, True, path)
        try:
            runner.adapter = client()
            return runner.process(raw, require_account=True)
        finally:
            runner.close()
    try:
        reporter.start(30, errors.append)
        with ThreadPoolExecutor(max_workers=1) as pool:
            result = pool.submit(submit).result(timeout=7)
        assert result["data"]["terminal_confirmed"] and result["data"]["order_id"] == TICKET
        assert [method for method, _ in writes] == ["place", "cancel"]
        assert listener.process(raw)["duplicate"]
    finally:
        reporter.close()
        listener.close()
    assert not errors


def test_missing_working_ticket_needs_terminal_detail_and_stale_rows_cannot_reopen_it(tmp_path):
    worker = Runner("alpaca", config(), True, tmp_path / "commands.sqlite3")
    producer = Mock()
    producer.send.return_value.get.return_value = SimpleNamespace(partition=0, offset=2)
    publisher = SnapshotPublisher(tmp_path / "outbox", config()["routing"], producer)
    reporter = RuntimeSnapshots(worker, publisher)
    reporter._older_orders = Mock(return_value=[])
    stamp = datetime.now(timezone.utc).isoformat()
    working = stock_order("alpaca", stamp=stamp)
    worker.adapter.orders_today = Mock(side_effect=[[working], [], [], [working]])
    worker.adapter._http = Mock()
    worker.adapter.http.request.side_effect = [BrokerError("temporarily missing"), {**working, "status": "canceled"}]
    try:
        def poll():
            return reporter._refresh("order_poll", account_read=False, independent=True)
        assert poll()["order_publication"]["delivered"] == 1
        assert poll()["errors"] and publisher.known_orders()[0]["status"] == "PARTIALLY_FILLED"
        assert poll()["order_publication"]["delivered"] == 1
        assert poll()["order_publication"]["delivered"] == 0
        final, = publisher.known_orders()
        assert final["status"] == "CANCELED" and final["filled_quantity"] == 1 and final["sequence"] == 1
    finally:
        publisher.close()
        worker.close()


def test_trade_station_cannot_cancel_an_aggregate_of_subaccounts(tmp_path):
    worker = Runner("tradestation", {**config(), "account_ids": ["native", "other"]}, True, tmp_path / "journal")
    worker.adapter._request = Mock()
    try:
        result = worker.process({"command_id": "cancel", "type": "CANCEL_OPEN_ORDERS", "symbol": "AAPL"})
        assert result["status"] == "rejected"
        worker.adapter._request.assert_not_called()
    finally:
        worker.close()


def test_partial_cancel_auth_failure_preserves_attempts_and_never_replays(tmp_path):
    worker = Runner("alpaca", config(), True, tmp_path / "journal")
    adapter = worker.adapter
    adapter._http = Mock()
    orders = [stock_order("alpaca", str(i)) for i in range(3)]
    adapter.http.request.side_effect = [orders, None, AuthenticationError("expired", no_submission=True)]
    cmd = {"command_id": "cancel-3", "type": "CANCEL_OPEN_ORDERS", "symbol": "BRK.B"}
    try:
        result = worker.process(cmd)
        assert result["authentication_required"] and result["status"] == "unknown"
        assert result["data"]["not_requested_order_ids"] == ["2"]
        assert worker.process(cmd)["duplicate"] and adapter.http.request.call_count == 3
        adapter.http.request.side_effect = [{**orders[0], "status": "canceled"}]
        assert worker.reconcile_pending()["status"] == "ok"
        assert adapter.http.request.call_args.args == ("GET", "/v2/orders/0")
        assert worker.process(cmd)["outcome"] == "found"
    finally:
        worker.close()


def test_ioc_with_lost_reply_survives_restart_and_uses_a_single_verified_cancel(tmp_path):
    cfg = {**config(), "ioc_cancel_after_seconds": 0, "cancel_confirmation_delays_seconds": [0]}
    raw = limit("alpaca", type="LIMIT_ORDER_IOC")
    path = tmp_path / "journal"
    first = Runner("alpaca", cfg, True, path)
    first.adapter.place_order = Mock(side_effect=OutcomeUnknown("lost reply"))
    try:
        assert first.process(raw)["status"] == "unknown"
        first.adapter.place_order.assert_called_once()
    finally:
        first.close()
    worker = Runner("alpaca", cfg, True, path)
    try:
        row = stock_order("alpaca", reference=worker.adapter.correlation(raw["command_id"]))
        worker.adapter.orders_today = Mock(return_value=[row])
        worker.adapter.place_order = Mock(side_effect=AssertionError("Replayed placement"))
        worker.adapter._http = Mock()
        worker.adapter.http.request.side_effect = [row, None, {**row, "status": "canceled"}]
        assert worker.recover_pending()["status"] == "reconciliation_required"
        assert worker.reconcile_pending()["pending"][0]["reason"] == "verified_ioc_ticket"
        assert verified_ioc_ids(worker.journal, worker.scope) == [raw["command_id"]]
        assert worker.recover_verified_ioc(raw["command_id"])["terminal_confirmed"]
        assert worker.trading_enabled() and worker.process(raw)["duplicate"]
        assert [call.args[0] for call in worker.adapter.http.request.call_args_list] == ["GET", "DELETE", "GET"]
        worker.adapter.place_order.assert_not_called()
    finally:
        worker.close()


def test_exact_symbol_mismatch_and_contradictory_webull_ack(tmp_path):
    worker = Runner("webull", config(), True, tmp_path / "journal")
    adapter = worker.adapter
    adapter._trade = Mock()
    adapter._pages = Mock(return_value=[{"orders": [stock_order("webull", reference="child")]}])
    adapter._call = Mock(return_value={"client_order_id": "child", "order_id": "different"})
    try:
        cmd = {"command_id": "bad-symbol", "type": "CANCEL_ORDER", "order_id": TICKET, "symbol": "IBM"}
        result = worker.process(cmd)
        assert result["status"] == "rejected" and result["requests_sent"] == 0
        adapter._call.assert_not_called()
        result = worker.process({**cmd, "command_id": "uncertain", "symbol": "BRK.B"})
        assert result["status"] == "unknown" and not worker.trading_enabled()
        adapter._call.assert_called_once()
    finally:
        worker.close()


def test_conflicting_ioc_references_stay_blocked_across_restart(tmp_path):
    cfg = {**config(), "ioc_cancel_after_seconds": 0}
    path = tmp_path / "journal"
    raw = limit("alpaca", type="LIMIT_ORDER_IOC")
    first = Runner("alpaca", cfg, True, path)
    first.adapter.place_order = Mock(side_effect=OutcomeUnknown("lost reply"))
    try:
        assert first.process(raw)["status"] == "unknown"
        with first.journal.db:
            for ticket in (TICKET, "different-ticket"):
                remember_ioc_ticket(first.journal.db, first.scope, raw["command_id"], ticket, 1)
    finally:
        first.close()
    restarted = Runner("alpaca", cfg, True, path)
    try:
        restarted.adapter.place_order = Mock()
        restarted.adapter._http = Mock()
        assert restarted.reconcile_pending()["pending"][0]["reason"] == "conflicting_broker_tickets"
        assert not verified_ioc_ids(restarted.journal, restarted.scope) and not restarted.trading_enabled()
        restarted.adapter.place_order.assert_not_called()
        restarted.adapter.http.request.assert_not_called()
    finally:
        restarted.close()


def test_webull_holdings_envelope_preserves_account_and_requires_reported_usd():
    adapter = Runner("webull", config()).adapter
    adapter._trade = Mock()
    positions = {"account_id": "native", "positions": [
        {"account_id": "native", "symbol": "IBM", "instrument_type": "EQUITY", "market": "US",
         "currency": "USD", "quantity": "4", "cost_price": "25"}]}
    usd = {"account_id": "native", "account_currency_assets": [{"currency": "USD", "cash_balance": "0"}]}
    adapter._call = Mock(side_effect=[usd, positions, usd, {**positions, "account_id": "other"},
        {**usd, "account_currency_assets": [{"currency": "CAD", "cash_balance": "50"}]}, positions])
    snapshot = collect_account(adapter, "webull")
    assert snapshot["cash"] == 0 and snapshot["positions"][0]["qty"] == 4
    with pytest.raises(BrokerError, match="account"):
        collect_account(adapter, "webull")
    with pytest.raises(BrokerError, match="USD"):
        collect_account(adapter, "webull")


def test_listener_redelivery_after_uncertain_auth_failure_keeps_recovery_running(tmp_path, monkeypatch):
    import kafka
    from common.consumer import consume

    worker = Runner("alpaca", config(), True, tmp_path / "journal")
    worker.adapter.place_order = Mock(side_effect=AuthenticationError("lost authenticated reply"))
    raw = limit("alpaca")
    try:
        result = worker.process(raw)
        assert result["status"] == "authentication_required" and result["submission_outcome"] == "unknown"
        record = SimpleNamespace(topic="trading-commands", partition=0, offset=4,
            timestamp=int(datetime.now(timezone.utc).timestamp() * 1000), value=json.dumps(raw).encode())
        consumer = Mock()
        consumer.poll.return_value = {0: [record]}
        monkeypatch.setattr(kafka, "KafkaConsumer", Mock(return_value=consumer))
        consume(worker, {"kafka": {"publish_snapshots": False}}, max_messages=1)
        consumer.commit.assert_called_once()
        worker.adapter.place_order.assert_called_once()
        assert not worker.trading_enabled() and worker.journal.unresolved(worker.scope)
    finally:
        worker.close()


def test_coarse_monotonic_tick_cannot_shorten_the_verified_ioc_hold(tmp_path, monkeypatch):
    from common import timed_cancel

    worker = Runner("alpaca", {**config(), "cancel_confirmation_delays_seconds": [0]}, True, tmp_path / "journal")
    worker.adapter.place_order = Mock(return_value={"id": TICKET})
    elapsed = [10.015]
    def advance(seconds):
        elapsed[0] += seconds
    def detail(*_):
        advance(.005)
        return {}, "canceled" if writes else "new"
    writes = []
    monkeypatch.setattr(timed_cancel.time, "monotonic", lambda: int(elapsed[0] / .016) * .016)
    monkeypatch.setattr(timed_cancel.time, "time", lambda: 1700000000 + elapsed[0])
    monkeypatch.setattr(timed_cancel.time, "sleep", advance)
    monkeypatch.setattr(timed_cancel.time, "get_clock_info", lambda _: SimpleNamespace(resolution=.016))
    monkeypatch.setattr(timed_cancel, "_detail", detail)
    monkeypatch.setattr(timed_cancel, "_write_cancel", lambda *_, **__: writes.append(elapsed[0]))
    try:
        assert worker.process(limit("alpaca", type="LIMIT_ORDER_IOC"))["data"]["terminal_confirmed"]
        assert len(writes) == 1 and writes[0] == pytest.approx(11.015, abs=1e-6)
    finally:
        worker.close()
