"""核对站点资料和可真实连接的模拟设备接口。"""

from contextlib import contextmanager
import json
import threading
import unittest
from urllib.request import Request, urlopen

from device_peer import CASES, ObservationPeer, load_case


@contextmanager
def peer():
    with ObservationPeer(("127.0.0.1", 0), CASES) as server:
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}"
        finally:
            server.shutdown()
            worker.join(timeout=5)


def request(base, path, payload=None):
    body = None if payload is None else json.dumps(payload).encode("utf-8")
    with urlopen(Request(base + path, data=body), timeout=4) as response:
        return response.status, json.load(response)


class PeerTests(unittest.TestCase):
    def test_station_and_stepwise_feed(self):
        station, records = load_case(CASES)
        self.assertGreater(len(records), 2)
        with peer() as base:
            self.assertEqual(request(base, "/station"), (200, station))
            self.assertEqual(request(base, "/events")[1], {"events": [], "next": 0})
            self.assertEqual(request(base, "/advance", {"through": 2}), (200, {"through": 2}))
            self.assertEqual(request(base, "/events?after=0&limit=1")[1], {"events": records[:1], "next": 1})
            self.assertEqual(request(base, "/events?after=1")[1], {"events": records[1:2], "next": 2})
            request(base, "/advance", {"through": len(records)})
            self.assertEqual(request(base, "/events?after=2")[1]["events"], records[2:])

    def test_command_receipt_does_not_create_device_observation(self):
        with peer() as base:
            command = {"target": "loopback", "operation": "inspect", "ref": "run-1",
                       "params": {"lane": "A"}}
            self.assertEqual(request(base, "/commands", command), (202, {"ref": "run-1", "receipt": 1}))
            self.assertEqual(request(base, "/commands")[1]["commands"], [command])
            self.assertEqual(request(base, "/events")[1]["events"], [])


if __name__ == "__main__":
    unittest.main()
