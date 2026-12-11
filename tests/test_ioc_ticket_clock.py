"""Independent ticket discovery must beat a late submission reply without two cancels."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from threading import Event
from time import time
from unittest.mock import Mock

from bitget.feedback import CommandFeedback
from common import timed_cancel
from common.runner import Runner
from test_bitget_ioc import config, detail, instrument, payload


def test_stock_monitor_can_cancel_before_the_submit_socket_returns(tmp_path):
    path = tmp_path / "commands.sqlite3"
    cfg = config(routing={"account_id":"TEST", "account_num_id":1})
    submitted, cancelled = Event(), Event()
    requests, writes = [], []
    def request(method, route, params=None, payload=None):
        if route.endswith("/place-order"):
            requests.append(payload)
            submitted.set()
            assert cancelled.wait(5), "A late submit reply must not own the IOC clock"
            return {"orderId":"accepted-id"}
        if route.endswith("/cancel-order"):
            writes.append((time(), payload["orderId"]))
            cancelled.set()
            return {"orderId":"accepted-id"}
        assert route.endswith("/order-detail")
        return detail("Canceled" if cancelled.is_set() else "New", remark=requests[0]["remark"])

    def runner():
        r = Runner("bitget", cfg, True, path)
        r.adapter._stock_instrument = Mock(return_value=instrument()["list"][0])
        r.adapter._request = request
        return r
    def submit():
        r = runner()
        try:return r.process(payload())
        finally:r.close()
    observer = runner()
    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            job = pool.submit(submit)
            assert submitted.wait(3)
            feedback = CommandFeedback(observer)
            feedback.refresh()
            snapshot = {"order_id":"accepted-id", "symbol":"AAPL", "side":"BUY",
                        "order_type":"LIMIT", "quantity":.125, "limit_price":190.5}
            observed = datetime.now(timezone.utc)
            linked = feedback.correlate(snapshot, requests[0]["remark"], observed_at=observed)
            identity = linked["command_id"]
            assert timed_cancel.verified_ioc_ids(observer.journal, observer.scope) == [identity]
            result = observer.recover_verified_ioc(identity)
            assert result["terminal_confirmed"]
            assert job.result(timeout=3)["data"]["terminal_confirmed"]
            assert len(writes) == 1 and writes[0][1] == "accepted-id"
            assert 0.995 <= writes[0][0] - observed.timestamp() < 2
    finally:
        cancelled.set()
        observer.close()


def test_every_direct_adapter_defaults_to_one_second_from_a_verified_ticket():
    from test_timed_cancel import adapter, command
    for broker in sorted(timed_cancel.BROKERS):
        instance = adapter(broker)
        instruction = command(broker)
        instruction["time_in_force"] = "ioc"
        converted, plan = timed_cancel.prepare(instance, broker, instruction)
        assert converted["time_in_force"] == "day"
        assert plan["enabled"] and plan["cancel_after_seconds"] == 1
        assert plan["requested_time_in_force"] == "ioc"


def test_manual_id_after_missing_reply_starts_new_deadline(tmp_path):
    from common.errors import OutcomeUnknown
    r = Runner("bitget", config(), True, tmp_path / "late.sqlite3")
    try:
        r.adapter._stock_instrument = Mock(return_value=instrument()["list"][0])
        r.adapter._request = Mock(side_effect=OutcomeUnknown("No ticket in the reply"))
        outcome = r.process(payload())
        assert outcome["status"] == "unknown"
        pending, = r.unresolved_timed()
        assert pending["deadline_at"] is None
        before = time()
        linked = r.journal.reconcile(r.scope,pending["command_id"],"found","Reviewed exact broker ticket","accepted-id")
        assert before + 1 <= linked["ioc_cancel_due_at"] <= time() + 1
        calls = []
        def request(method, route, params=None, payload=None):
            if route.endswith("/cancel-order"):
                calls.append(time())
                return {"orderId":"accepted-id"}
            return detail("Canceled" if calls else "New")
        r.adapter._request = request
        assert r.recover_verified_ioc(pending["command_id"])["terminal_confirmed"]
        assert len(calls) == 1 and calls[0] >= linked["ioc_cancel_due_at"] - .005
    finally:r.close()


def test_independent_and_transfer_timers_share_ten_slots(tmp_path, monkeypatch):
    runner = Runner("bitget", config(), True, tmp_path / "orders.sqlite3")
    runner.start_ioc_timers()
    runner.adapter._stock_instrument = Mock(return_value=instrument()["list"][0])
    from concurrent.futures import FIRST_COMPLETED, wait
    from threading import Barrier

    placed, settled = [], []
    started = Barrier(11, timeout=5)
    release_first, release_rest = Event(), Event()

    def place(command):
        placed.append(command["id"])
        return {"orderId": "ticket-" + command["id"]}

    def finish(adapter, broker, journal, scope, record, **kw):
        if record["command_id"] != "order-10":
            started.wait()
            gate = release_first if record["command_id"] == "order-0" else release_rest
            assert gate.wait(5)
        settled.append(record["command_id"])
        result = timed_cancel._result(record, "no_action", terminal_confirmed=True)
        record["result"] = result
        timed_cancel._save(journal, scope, record, "complete")
        return result

    def capacity_wait(jobs, *, return_when):
        assert len(jobs) == len(placed) == 10
        assert return_when == FIRST_COMPLETED
        release_first.set()
        return wait(jobs, timeout=3, return_when=return_when)

    monkeypatch.setattr(runner.adapter, "place_order", place)
    monkeypatch.setattr(timed_cancel, "_finish_pending", finish)
    monkeypatch.setattr("common.runner.wait", capacity_wait)
    try:
        for i in range(11):
            if i == 10:
                started.wait()
                assert len(placed) == 10
            command = payload(id=f"order-{i}", trading_mode="T" if i else "G",
                              ioc_cancel_after_ms=5000 if i % 2 else 0)
            receipt = runner.process(command)
            assert receipt["data"]["completion_pending"]
            assert runner.process(command)["duplicate"]
        assert release_first.is_set()
    finally:
        release_first.set()
        release_rest.set()
        runner.close()
    assert len(placed) == len(settled) == 11
    assert sorted(placed) == sorted(settled)


def test_early_monitor_claim_keeps_the_transfer_consumer_free(tmp_path, monkeypatch):
    from threading import current_thread

    runner = Runner("bitget", config(), True, tmp_path / "orders.sqlite3")
    runner.start_ioc_timers()
    runner.adapter._stock_instrument = Mock(return_value=instrument()["list"][0])
    intake = current_thread()
    completed = []

    def place(command):
        # The monitor has persisted the exact ticket while the submit was in flight.
        row = runner.journal.db.execute(
            "SELECT record FROM timed_cancellations WHERE scope=? AND command_id=?",
            (runner.scope, command["id"])).fetchone()
        import json
        record = json.loads(row[0])
        record["order_id"] = "accepted-id"
        timed_cancel._save(runner.journal, runner.scope, record, "cancel_pending")
        return {"orderId": "accepted-id"}

    def finish(adapter, broker, journal, scope, record, **kw):
        assert current_thread() is not intake
        completed.append(record["order_id"])
        result = timed_cancel._result(record, "no_action", terminal_confirmed=True)
        record["result"] = result
        timed_cancel._save(journal, scope, record, "complete")
        return result

    monkeypatch.setattr(runner.adapter, "place_order", place)
    monkeypatch.setattr(timed_cancel, "_finish_pending", finish)
    request = payload(trading_mode="T", ioc_cancel_after_ms=5000)
    try:
        assert runner.process(request)["data"]["completion_pending"]
        runner.drain_iocs()
        assert runner.process(request)["data"]["submission"] == {"orderId": "accepted-id"}
        assert completed == ["accepted-id"]
    finally:
        runner.close()
