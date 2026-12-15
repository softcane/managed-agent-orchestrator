#!/usr/bin/env python3
"""Check the webhook contract over HTTP across processes sharing one database."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import http.client
import importlib.util
import json
import multiprocessing
from pathlib import Path
import sys
import tempfile
import threading
import unittest


HOST = "127.0.0.1"
TIMEOUT = 10
EVENT = {"event_id": "shared-event", "customer": "Ada", "amount_cents": 1250}


def serve(service, database, ready):
    spec = importlib.util.spec_from_file_location("candidate_service", service)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    with module.create_server(HOST, 0, str(database)) as server:
        with ready:
            ready.send(server.server_port)
        server.serve_forever()


@contextmanager
def start_server(service, database):
    context = multiprocessing.get_context("spawn")
    reader, writer = context.Pipe(duplex=False)
    process = context.Process(target=serve, args=(service, database, writer))
    process.start()
    try:
        with reader, writer:
            writer.close()
            if not reader.poll(TIMEOUT):
                raise TimeoutError("server did not report its listening port")
            port = reader.recv()
        yield port
    finally:
        process.terminate()
        process.join(TIMEOUT)
        if process.is_alive():
            process.kill()
            process.join()
        process.close()


def request(port, event=None):
    connection = http.client.HTTPConnection(HOST, port, timeout=TIMEOUT)
    try:
        if event is None:
            connection.request("GET", "/orders")
        else:
            connection.request(
                "POST", "/webhooks/orders", json.dumps(event),
                {"Content-Type": "application/json"},
            )
        response = connection.getresponse()
        return response.status, json.loads(response.read(65536))
    finally:
        connection.close()


def simultaneous(deliveries):
    barrier = threading.Barrier(len(deliveries))

    def send(delivery):
        barrier.wait(TIMEOUT)
        return request(*delivery)

    with ThreadPoolExecutor(max_workers=len(deliveries)) as executor:
        return list(executor.map(send, deliveries))


class SharedDatabaseContract(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.database = Path(directory.name) / "orders.sqlite"

    def server(self):
        return start_server(self.service, self.database)

    def test_simultaneous_first_delivery_across_two_processes(self):
        with self.server() as first, self.server() as second:
            replies = simultaneous([(port, EVENT) for port in (first, second) * 4])
            status, body = replies[0]
            self.assertEqual(status, 200)
            self.assertIs(type(body["order_id"]), int)
            self.assertEqual(replies, [(200, body)] * 8)
            expected = (200, {"orders": [{"id": body["order_id"], **EVENT}]})
            self.assertEqual(request(first), expected)
            self.assertEqual(request(second), expected)

    def test_competing_payloads_keep_one_winner_across_restart(self):
        conflict = {**EVENT, "customer": "Grace", "amount_cents": 1300}
        with self.server() as first, self.server() as second:
            deliveries = [(first, EVENT), (first, conflict), (second, conflict), (second, EVENT)] * 2
            replies = simultaneous(deliveries)
            winners = [(event, body) for (_, event), (status, body) in zip(deliveries, replies)
                       if status == 200]
            self.assertEqual(len(winners), 4, "one payload must win all four of its deliveries")
            winner, accepted = winners[0]
            self.assertIs(type(accepted["order_id"]), int)
            loser = conflict if winner == EVENT else EVENT

            for (_, event), reply in zip(deliveries, replies):
                if event == winner:
                    self.assertEqual(reply, (200, accepted))
                else:
                    self.assertEqual(reply[0], 409)
            expected = (200, {"orders": [{"id": accepted["order_id"], **winner}]})
            self.assertEqual(request(first), expected)
            self.assertEqual(request(second), expected)

        with self.server() as restarted:
            self.assertEqual(request(restarted), expected)
            self.assertEqual(request(restarted, winner), (200, accepted))
            self.assertEqual(request(restarted, loser)[0], 409)
            self.assertEqual(request(restarted), expected)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("service", type=Path)
    args = parser.parse_args()
    SharedDatabaseContract.service = args.service.resolve(strict=True)
    suite = unittest.defaultTestLoader.loadTestsFromTestCase(SharedDatabaseContract)
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    raise SystemExit(main())
