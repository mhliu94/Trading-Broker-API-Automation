"""Exact command correlation and durable, zero-fill rejection feedback.

No broker writes occur here. A local rejection has a namespaced synthetic ID;
it must never be confused with a broker order or an uncertain submission.
"""
from datetime import datetime, timezone
from contextlib import closing
from collections import defaultdict
from decimal import Decimal
import hashlib
import json
import re
import sqlite3

from common.errors import BrokerError
from common.publication import validate_order_snapshot
from common.utils import iso_utc, parse_time


def command_time(payload, kafka_timestamp_ms=None):
    for key in ('ts', 'timestamp', 'timeStamp', 'created_at', 'createdAt', 'issued_at', 'issuedAt'):
        if payload.get(key) is not None:
            try:
                return iso_utc(parse_time(payload[key]))
            except (BrokerError, ValueError, TypeError, OverflowError, OSError):
                pass
    if kafka_timestamp_ms is not None:
        return iso_utc(datetime.fromtimestamp(kafka_timestamp_ms / 1000, timezone.utc))
    return iso_utc(datetime.now(timezone.utc))


class CommandFeedback:
    def __init__(self, runner):
        self.path, self.scope = runner.journal_path, runner.scope
        self.broker = runner.broker
        self.client_reference = runner.adapter.correlation
        self.routing = {k: v for k, v in runner.config.get('routing', {}).items()
                        if k in ('account_id', 'account_num_id')}
        self.records = []
        self.by_ticket = defaultdict(set)
        self.by_client = defaultdict(set)
        self.unnumbered_iocs = set()
        self.ticket_verified = None

    def refresh(self):
        # Independent connection: monitoring must never use the command thread's
        # SQLite connection. Only this stable account scope is eligible.
        with closing(sqlite3.connect(self.path.resolve().as_uri() + '?mode=ro', uri=True, timeout=5)) as db:
            rows = db.execute('SELECT command,result FROM commands WHERE scope=?', (self.scope,)).fetchall()
            if db.execute("SELECT 1 FROM sqlite_master WHERE name='ioc_ticket_clocks'").fetchone():
                waiting = db.execute("""SELECT command_id,record FROM timed_cancellations
                    WHERE scope=? AND state IN ('submission_pending','submission_unknown')""", (self.scope,))
                self.unnumbered_iocs = {cid for cid, raw in waiting if json.loads(raw).get('requested_time_in_force') == 'ioc'}
        self.records = [(json.loads(c), json.loads(r) if r else {}) for c, r in rows if c]
        self.by_ticket.clear()
        self.by_client.clear()
        for index, (command, result) in enumerate(self.records):
            if command.get('action') != 'place_order':
                continue
            broker_id = self.broker_id(result)
            if broker_id:
                self.by_ticket[broker_id].add(index)
            if not self._unsubmitted(result):
                self.by_client[self.client_reference(command['id'])].add(index)

    @staticmethod
    def _unsubmitted(result):
        return (result.get('submission_outcome') == 'not_submitted'
                or result.get('outcome') in ('not_submitted', 'rejected') and not result.get('broker_order_id'))

    def broker_id(self, result):
        data = result.get('data') or {}
        # Reconciliation and timed workflows already store the verified ticket.
        ticket = result.get('broker_order_id') or data.get('order_id')
        if ticket:
            return ticket
        if self.broker == 'tradestation':
            orders = data.get('Orders') or []
            return orders[0].get('OrderID') if len(orders) == 1 else None
        return data.get('orderId' if self.broker == 'bitget' else 'id')

    def correlate(self, snapshot, remark=None, *, observed_at=None):
        reference = remark if self.broker == 'bitget' else snapshot.get('client_order_id')
        matches = self.by_ticket.get(snapshot['order_id'], set()) | self.by_client.get(reference, set())
        if not matches:
            return snapshot
        if len(matches) != 1:
            raise BrokerError('Multiple commands claim the same broker order')
        command, result = self.records[next(iter(matches))]
        broker_id = self.broker_id(result)
        expected_client = self.client_reference(command['id'])
        if (broker_id and broker_id != snapshot['order_id']
                or reference and reference != expected_client):
            raise BrokerError('Broker order ID conflicts with its client reference')
        if (command['symbol'].removesuffix('.US') != snapshot['symbol']
                or command['side'].upper() != snapshot['side']
                or Decimal(command['quantity']) != Decimal(str(snapshot['quantity']))
                or command['order_type'].upper() != snapshot['order_type']
                or command.get('limit_price') is not None
                and Decimal(command['limit_price']) != Decimal(str(snapshot.get('limit_price')))
                or snapshot.get('command_id', command['id']) != command['id']):
            raise BrokerError('Broker order metadata conflicts with its command')
        if observed_at is not None and command['id'] in self.unnumbered_iocs and reference == expected_client:
            from common.timed_cancel import remember_ioc_ticket
            with closing(sqlite3.connect(self.path, timeout=5)) as db, db:
                first = remember_ioc_ticket(db, self.scope, command['id'], snapshot['order_id'], observed_at.timestamp())
            self.unnumbered_iocs.discard(command['id'])
            if first is not None and self.ticket_verified:
                self.ticket_verified(command['id'])
        return {**snapshot, 'command_id': command['id']}

    def correlate_batch(self, rows, errors, observed_at=None):
        tickets = defaultdict(set)
        for row in rows:
            reference = row.get('client_order_id')
            if reference in self.by_client:
                tickets[reference].add(row['order_id'])
        linked = []
        for row in rows:
            try:
                if len(tickets.get(row.get('client_order_id'), ())) > 1:
                    raise BrokerError('Multiple broker tickets carry the same command reference')
                linked.append(self.correlate(row, observed_at=observed_at))
            except (BrokerError, ArithmeticError, ValueError) as exc:
                errors.append({'component': 'order_correlation', 'order_id': row['order_id'],
                               'error_type': type(exc).__name__, 'error': str(exc)})
        return linked

    def rejections(self):
        rows = []
        for command, result in self.records:
            if command.get('action') != 'place_order' or self.broker_id(result):
                continue
            proven = (result.get('status') == 'rejected'
                      and result.get('submission_outcome') == 'not_submitted')
            reviewed = (result.get('status') == 'reconciled'
                        and result.get('outcome') in ('not_submitted', 'rejected')
                        and bool(result.get('evidence')))
            if not (proven or reviewed):
                continue
            created = result.get('feedback_created_at')
            if not created:
                # Legacy KTrader IDs embed the original command timestamp.
                stamp = re.search(r'\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z', command['id'])
                previous = result.get('previous_result') or {}
                created = (previous.get('feedback_created_at') or (stamp.group() if stamp else None)
                           or result.get('observed_at') or result.get('reconciled_at'))
            if not created:
                raise BrokerError('Rejected command lacks a durable source timestamp')
            updated = result.get('observed_at') or result.get('reconciled_at') or created
            updated = iso_utc(max(parse_time(created), parse_time(updated)))
            reason = result.get('error') or result.get('evidence') or 'Request was not submitted'
            origin = 'Local validation' if result.get('requests_sent') == 0 else 'Submission rejection'
            row = {**self.routing, 'schema_version': 1,
                   'order_id': 'rejected:' + hashlib.sha256(command['id'].encode()).hexdigest(),
                   'command_id': command['id'], 'created_at': created, 'updated_at': updated,
                   'symbol': command['symbol'].removesuffix('.US'), 'side': command['side'].upper(),
                   'order_type': command['order_type'].upper(), 'status': 'REJECTED',
                   'quantity': Decimal(command['quantity']), 'filled_quantity': 0,
                   'average_fill_price': None, 'currency': 'USD',
                   'time_in_force': command['time_in_force'],
                   'message': (origin + '; no broker order accepted. ' + reason)[:2000]}
            if command.get('limit_price') is not None:
                row['limit_price'] = Decimal(command['limit_price'])
            rows.append(validate_order_snapshot(row))
        return rows
