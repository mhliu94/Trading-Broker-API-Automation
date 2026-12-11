"""Resolve uncertain outcomes from exact order reads, without repeating writes."""
import json
from contextlib import nullcontext
from datetime import datetime, timezone
import time

from .cancellation import _order_symbol
from .equity_scope import us_stock_symbol
from .errors import AuthenticationError, BrokerError
from .feedback import CommandFeedback
from .journal import encoded
from .snapshots import collect_orders
from .timed_cancel import _detail, _terminal, _result, _save, ioc_lock, read_order_detail, remember_ioc_ticket
from .utils import iso_utc, parse_time, today_window


FILL_FIELDS = {"bitget": "executedQuantity", "alpaca": "filled_qty", "robinhood": "cumulative_quantity",
               "longbridge": "executed_quantity", "webull": "filled_quantity"}


def _conflicting_tickets(journal, scope):
    if not journal.db.execute("SELECT 1 FROM sqlite_master WHERE name='ioc_ticket_clocks'").fetchone():
        return set()
    return {cid for cid, in journal.db.execute(
        "SELECT command_id FROM ioc_ticket_clocks WHERE scope=? AND conflict", (scope,))}


def finish_recovered_commands(journal, scope):
    """Close the crash window between a durable timed result and the outer command."""
    if not journal.db.execute("SELECT 1 FROM sqlite_master WHERE name='timed_cancellations'").fetchone():
        return
    records = journal.db.execute("""SELECT t.command_id,t.record FROM timed_cancellations t
        JOIN commands c ON c.scope=t.scope AND c.id=t.command_id
        WHERE t.scope=? AND t.state='complete' AND c.state IN ('pending','unknown')""", (scope,)).fetchall()
    conflicts = _conflicting_tickets(journal, scope) if records else set()
    for command_id, raw in records:
        if command_id in conflicts:
            continue
        record = json.loads(raw)
        outcome = record.get("result", {})
        if outcome.get("terminal_confirmed") and record.get("order_id"):
            journal.reconcile(scope, command_id, "found",
                "Durable timed-cancellation record contains exact broker terminal-state confirmation", record["order_id"])
        elif outcome.get("submission_outcome") == "not_submitted" and not record.get("order_id"):
            journal.reconcile(scope, command_id, "not_submitted",
                "Durable timed workflow contains verified rejection before acceptance. " + str(outcome.get("message", "")))


def _find_placement(runner, command, stamp):
    lower, upper = today_window(runner.config.get("timezone", "America/New_York"), parse_time(stamp) if stamp else None)
    reference = runner.adapter.correlation(command["id"])
    rows = collect_orders(runner.adapter, runner.broker, lower, upper)
    matches = [row for row in rows if row.get("client_order_id") == reference]
    if not matches:
        return None
    if len(matches) != 1:
        raise BrokerError("Multiple broker orders carry the same client reference")
    feedback = CommandFeedback(runner)
    feedback.refresh()
    row = feedback.correlate(matches[0])
    if row.get("command_id") != command["id"]:
        raise BrokerError("Observed order could not be linked to the pending command")
    return row


def _outcome(broker, states):
    if all(_terminal(broker, state)[1] for state in states):
        return "canceled"
    if all(state.lower() in {"filled", "filledstatus", "fll"} for state in states):
        return "filled"
    if all(state.lower() in {"rejected", "rejectedstatus", "rej", "failed"} for state in states):
        return "rejected"
    return "found"


def _complete_timed(journal, scope, record, detail, state):
    identity = record["command_id"]
    ioc = record.get("requested_time_in_force") == "ioc"
    with (ioc_lock(journal, scope, identity) if ioc else nullcontext()):
        if ioc and identity in _conflicting_tickets(journal, scope):
            return False
        current, = journal.db.execute(
            "SELECT record FROM timed_cancellations WHERE scope=? AND command_id=?", (scope, identity)).fetchone()
        latest = json.loads(current)
        if latest.get("order_id") != record["order_id"]:
            return False
        if latest["state"] != "complete":
            latest["result"] = _result(latest, "no_action", terminal_confirmed=True, terminal_state=state,
                cancellation_confirmed=_terminal(record["broker"], state)[1], order=detail)
            _save(journal, scope, latest, "complete")
        return True


def reconcile(runner):
    journal, scope = runner.journal, runner.scope
    broker = runner.broker
    finish_recovered_commands(journal, scope)
    waiting = {item["id"]: item for item in journal.unresolved(scope)}
    timed = {}
    if journal.db.execute("SELECT 1 FROM sqlite_master WHERE name='timed_cancellations'").fetchone():
        timed = {command_id: json.loads(raw) for command_id, raw in journal.db.execute(
            "SELECT command_id,record FROM timed_cancellations WHERE scope=? "
            "AND state NOT IN ('complete','authentication_rejected')", (scope,))}
    resolved, pending = [], []
    conflicts = _conflicting_tickets(journal, scope)
    for command_id in dict.fromkeys([*waiting, *timed]):
        if command_id in conflicts:
            pending.append({"command_id": command_id, "reason": "conflicting_broker_tickets"})
            continue
        item = waiting.get(command_id, {})
        command = item.get("command") or {}
        record = timed.get(command_id)
        if record and record.get("broker") != broker:
            pending.append({"command_id": command_id, "reason": "timed_ticket_broker_mismatch"})
            continue
        targets = []
        if record and record.get("order_id"):
            targets = [{"order_id": record["order_id"]}]
        elif not record and command.get("action") in {"cancel_order", "cancel_open_orders"}:
            requests = (item.get("result") or {}).get("data", {}).get("requests", [])
            targets = [target for target in requests
                       if target.get("status") in {"outcome_unknown", "cancel_requested"}]
            if not targets and command.get("action") == "cancel_order" and command.get("order_id"):
                targets = [{"order_id": command["order_id"], "symbol": command.get("symbol")}]
        observations = []
        try:
            unidentified_ioc = (record and not record.get("order_id") and record.get("requested_time_in_force") == "ioc"
                                and record.get("state") in {"submission_pending", "submission_unknown"})
            if (not record or unidentified_ioc) and broker != "bitget" and command.get("action") == "place_order":
                result = item.get("result") or {}
                stamp = record["dispatch_at"] if record else result.get("feedback_created_at") or result.get("observed_at")
                placed = _find_placement(runner, command, stamp)
                if placed:
                    if unidentified_ioc:
                        with journal.db:
                            first = remember_ioc_ticket(journal.db, scope, command_id, placed["order_id"], time.time())
                        pending.append({"command_id": command_id, "order_id": placed["order_id"],
                                        "reason": "verified_ioc_ticket" if first is not None else "conflicting_broker_tickets"})
                        continue
                    evidence = {"source": "US-stock history with exact client reference", "writes_sent": 0,
                                "observed_at": iso_utc(datetime.now(timezone.utc)), "orders": [placed]}
                    journal.reconcile(scope, command_id, "found", encoded(evidence), placed["order_id"])
                    resolved.append({"command_id": command_id, **evidence})
                    continue
            for target in targets:
                if record:
                    row, state = _detail(runner.adapter, broker, record)
                else:
                    row, state = read_order_detail(runner.adapter, broker, target["order_id"], target.get("client_order_id"))
                symbol = _order_symbol(broker, row)
                expected = target.get("symbol") or command.get("symbol")
                if expected and us_stock_symbol(expected) != us_stock_symbol(symbol):
                    raise BrokerError("Reconciliation order symbol differs from the cancellation target")
                filled = (row["Legs"][0].get("ExecQuantity") if broker == "tradestation" else row.get(FILL_FIELDS[broker]))
                observations.append({"order_id": target["order_id"], "symbol": symbol,
                                     "status": state, "executed_quantity": filled})
            if not observations or any(not _terminal(broker, order["status"])[0] for order in observations):
                pending.append({"command_id": command_id, "orders": observations,
                                "reason": "awaiting_terminal_status" if observations else "no_confirmed_order_reference"})
                continue
        except AuthenticationError:
            raise
        except Exception as exc:
            pending.append({"command_id": command_id, "orders": observations,
                            "error_type": type(exc).__name__,
                            "error": str(exc) if isinstance(exc, BrokerError) else "Order status read failed"})
            continue
        evidence = {"source": ("Stock+" if broker == "bitget" else broker) + " exact order detail",
                    "observed_at": iso_utc(datetime.now(timezone.utc)),
                    "orders": observations, "writes_sent": 0}
        data = (item.get("result") or {}).get("data") or {}
        unrequested = data.get("not_requested_order_ids", [])
        if unrequested:
            evidence["not_requested_order_ids"] = unrequested
        rejected = [target["order_id"] for target in data.get("requests", []) if target.get("status") == "cancel_rejected"]
        if rejected:
            evidence["cancel_rejected_order_ids"] = rejected
        if record and not _complete_timed(journal, scope, record, row, observations[0]["status"]):
            pending.append({"command_id": command_id, "reason": "conflicting_broker_tickets"})
            continue
        if command_id in waiting:
            journal.reconcile(scope, command_id, "found" if unrequested or rejected else _outcome(broker, [row["status"] for row in observations]),
                              encoded(evidence), observations[0]["order_id"])
        resolved.append({"command_id": command_id, **evidence})
    return {"status": "pending" if pending else "ok", "resolved": resolved,
            "pending": pending, "orders_replayed": False, "writes_sent": 0}
