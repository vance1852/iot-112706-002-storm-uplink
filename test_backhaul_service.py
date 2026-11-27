"""核对回传联调服务的调度、台账与操作台行为。"""

from contextlib import contextmanager
import json
from pathlib import Path
import tempfile
import threading
import unittest
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from backhaul_service import BackhaulService, ConsoleServer
from device_peer import CASES, ObservationPeer

CONTINUED = Path(__file__).with_name("observations-continued")


@contextmanager
def peer(case):
    with ObservationPeer(("127.0.0.1", 0), case) as server:
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}"
        finally:
            server.shutdown()
            worker.join(timeout=5)


@contextmanager
def console(service):
    with ConsoleServer(("127.0.0.1", 0), service) as server:
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}"
        finally:
            server.shutdown()
            worker.join(timeout=5)


def call(base, path, payload=None):
    body = None if payload is None else json.dumps(payload).encode("utf-8")
    with urlopen(Request(base + path, data=body), timeout=4) as response:
        return response.status, json.load(response)


def call_status(base, path):
    try:
        with urlopen(base + path, timeout=4) as response:
            return response.status
    except HTTPError as error:
        return error.code


def write_case(root, station, events):
    path = Path(root)
    path.mkdir(parents=True, exist_ok=True)
    (path / "station.json").write_text(
        json.dumps(station, ensure_ascii=False), encoding="utf-8")
    lines = []
    for index, (at, source, kind, fields) in enumerate(events, 1):
        envelope = {"cursor": index, "at": at, "source": source, "kind": kind,
                    "fields": fields}
        lines.append(json.dumps(envelope, ensure_ascii=False))
    (path / "wire.ndjson").write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def station(gateways, **extra):
    site = {"id": "drill-synthetic", "gateways": gateways,
            "priority": {"alarm": 2, "archive": 1},
            "archive_window_count": 3, "link_preference": ["main", "back"]}
    site.update(extra)
    return site


def frame(gateway, sensor, boot, seq, sample_s, size, priority, payload, at=0):
    return (at, gateway, "frame",
            {"gateway": gateway, "sensor": sensor, "boot": boot, "seq": seq,
             "sample_s": sample_s, "size": size, "priority": priority,
             "payload": payload})


def link(gateway, name, state, bytes_, through_s, at):
    return (at, "network", "link",
            {"gateway": gateway, "link": name, "state": state,
             "bytes": bytes_, "through_s": through_s})


class Drill:
    """推进一套演练：公布到 through 并让服务取一轮。"""

    def __init__(self, case):
        self.peer_context = peer(case)
        self.peer_url = self.peer_context.__enter__()
        self.service = BackhaulService(self.peer_url)
        self.console_context = console(self.service)
        self.base = self.console_context.__enter__()

    def advance(self, through):
        call(self.peer_url, "/advance", {"through": through})
        return call(self.base, "/console/poll", {})

    def commands(self, operation=None):
        entries = call(self.peer_url, "/commands")[1]["commands"]
        if operation:
            entries = [entry for entry in entries if entry["operation"] == operation]
        return entries

    def followups(self):
        return call(self.base, "/console/followups")[1]["followups"]

    def record(self, sensor, boot, seq):
        return call(self.base, f"/console/records/{sensor}/{boot}/{seq}")[1]

    def close(self):
        self.console_context.__exit__(None, None, None)
        self.peer_context.__exit__(None, None, None)


class MainDrillTests(unittest.TestCase):
    """用随仓库的演练资料核对告警优先、补送机会、回收与台账。"""

    def test_full_drill(self):
        drill = Drill(CASES)
        self.addCleanup(drill.close)

        drill.advance(7)
        sends = drill.commands("send")
        self.assertEqual(len(sends), 1)
        self.assertEqual(sends[0]["params"]["link"], "g1-main")
        self.assertEqual(sends[0]["params"]["frames"],
                         [["d2", "x8", 14], ["d1", "b1", 7]])

        drill.advance(11)
        sends = drill.commands("send")
        self.assertEqual(len(sends), 2)
        self.assertEqual(sends[1]["params"]["link"], "g2-back")
        self.assertEqual(sends[1]["params"]["frames"], [["d2", "x8", 16]])

        drill.advance(14)
        sends = drill.commands("send")
        self.assertEqual(len(sends), 3)
        self.assertEqual(sends[2]["params"]["frames"], [["d2", "x8", 15]])

        drill.advance(17)
        self.assertEqual(len(drill.commands("send")), 3)

        drill.advance(19)
        sends = drill.commands("send")
        self.assertEqual(len(sends), 5)
        self.assertEqual(sends[3]["params"]["frames"], [["d3", "a4", 1]])
        self.assertEqual(sends[4]["params"]["frames"], [["d1", "b1", 7]])

        drill.advance(22)
        sends = drill.commands("send")
        self.assertEqual(len(sends), 6)
        self.assertEqual(sends[5]["params"]["frames"],
                         [["d2", "x9", 14], ["d2", "x8", 15], ["d1", "b1", 8]])

        # 只回收机房已确认可按原帧取回的记录。
        releases = drill.commands("release")
        self.assertEqual(len(releases), 1)
        self.assertEqual(releases[0]["target"], "g1")
        self.assertEqual(releases[0]["params"]["frames"], [["d2", "x8", 14]])

        state = call(drill.base, "/console/state")[1]
        self.assertEqual(state["records"], 7)
        self.assertEqual(state["by_status"], {"已交接": 4, "在途": 3})
        self.assertEqual(state["lost"], 0)

        followups = drill.followups()
        self.assertEqual([entry["incident"] for entry in followups], ["sink-7", "sink-2"])
        self.assertEqual(followups[0]["todo"], "等待回传")
        self.assertEqual(followups[0]["current"]["phase"], "trigger")
        self.assertEqual(followups[1]["todo"], "无需跟进")
        self.assertEqual(followups[1]["current"]["phase"], "clear")
        self.assertEqual(followups[1]["handled_through"], 3)

        # 唯一副本曾被站点覆盖，但另一网关分担补送后已由机房确认。
        record = drill.record("d1", "b1", 7)
        self.assertEqual(record["status"], "已交接")
        self.assertEqual(record["overwritten_on"], ["g1"])
        self.assertEqual(record["held_by"], ["g2"])
        self.assertEqual(record["durable"]["ref"], "a38")

        record = drill.record("d2", "x8", 15)
        self.assertEqual(record["status"], "在途")
        self.assertEqual(len(record["attempts"]), 2)

        # 对端历史请求 a15 超时但机房后来确认落盘。
        receipts = call(drill.base, "/console/receipts")[1]
        self.assertEqual(receipts["peer_attempts"]["a15"]["landed"], True)
        self.assertEqual(sorted(item["ref"] for item in receipts["receipts"]),
                         ["a15", "a26", "a38"])

        gaps = call(drill.base, "/console/gaps")[1]
        self.assertEqual(gaps["gaps"], [])
        self.assertEqual(gaps["history"], [])

    def test_unknown_record_is_404(self):
        drill = Drill(CASES)
        self.addCleanup(drill.close)
        drill.advance(3)
        self.assertEqual(call_status(drill.base, "/console/records/d9/z1/99"), 404)


class IncidentTests(unittest.TestCase):
    """解除不被旧触发翻回，处置后的补录不挂重复待办。"""

    def test_clear_wins_and_handled_suppresses_duplicates(self):
        site = station({"g1": {"retention_bytes": 1000, "sensors": ["d1"],
                               "links": ["g1-main"]}})
        events = [
            link("g1", "g1-main", "up", 500, 100, at=0),
            frame("g1", "d1", "b1", 1, 1, 120, "alarm",
                  {"incident": "p-1", "phase": "clear", "ordinal": 3,
                   "depth_mm": 40}, at=1),
            frame("g1", "d1", "b1", 2, 2, 120, "alarm",
                  {"incident": "p-1", "phase": "trigger", "ordinal": 1,
                   "depth_mm": 150}, at=2),
            (3, "desk", "handled", {"incident": "p-1", "ordinal": 3,
                                    "desk": "desk-a"}),
            frame("g1", "d1", "b1", 3, 4, 120, "alarm",
                  {"incident": "p-1", "phase": "update", "ordinal": 2,
                   "depth_mm": 160}, at=4),
            (5, "desk", "durable",
             {"ref": "r1", "frames": [["d1", "b1", 1], ["d1", "b1", 2],
                                      ["d1", "b1", 3]]}),
        ]
        with tempfile.TemporaryDirectory() as root:
            case = write_case(root, site, events)
            drill = Drill(case)
            self.addCleanup(drill.close)

            drill.advance(2)
            (entry,) = drill.followups()
            self.assertEqual(entry["current"]["phase"], "clear")
            self.assertEqual(entry["current"]["ordinal"], 3)
            self.assertEqual(entry["missing_ordinals"], [1, 2])
            self.assertEqual(entry["todo"], "等待回传")

            drill.advance(3)
            (entry,) = drill.followups()
            self.assertEqual(entry["current"]["phase"], "clear")
            self.assertEqual(entry["missing_ordinals"], [2])

            drill.advance(4)
            (entry,) = drill.followups()
            self.assertEqual(entry["todo"], "无需跟进")
            self.assertEqual(entry["handled_through"], 3)

            drill.advance(6)
            (entry,) = drill.followups()
            self.assertEqual(entry["todo"], "无需跟进")
            self.assertEqual(entry["missing_ordinals"], [])
            for seq in (1, 2, 3):
                self.assertEqual(drill.record("d1", "b1", seq)["status"], "已交接")


class GapTests(unittest.TestCase):
    """站点覆盖未妥投的记录要报缺口，找到副本后重新核定。"""

    def test_gap_register_and_reassessment(self):
        site = station({
            "g1": {"retention_bytes": 1000, "sensors": ["d1"], "links": ["g1-main"]},
            "g2": {"retention_bytes": 1000, "sensors": ["d1"], "links": ["g2-main"]},
        })
        events = [
            frame("g1", "d1", "b1", 5, 0, 100, "archive", {"depth_mm": 9}, at=0),
            (1, "g1", "overwrite", {"gateway": "g1", "frames": [["d1", "b1", 5]]}),
            frame("g2", "d1", "b1", 5, 0, 100, "archive", {"depth_mm": 9}, at=2),
            link("g2", "g2-main", "up", 200, 10, at=3),
            (4, "desk", "durable", {"ref": "r9", "frames": [["d1", "b1", 5]]}),
        ]
        with tempfile.TemporaryDirectory() as root:
            case = write_case(root, site, events)
            drill = Drill(case)
            self.addCleanup(drill.close)

            drill.advance(2)
            record = drill.record("d1", "b1", 5)
            self.assertEqual(record["status"], "已丢失")
            self.assertIn("现场取证", record["verdict"])
            gaps = call(drill.base, "/console/gaps")[1]
            self.assertEqual(gaps["gaps"], [
                {"sensor": "d1", "boot": "b1", "ranges": [[5, 5]], "count": 1}])

            drill.advance(3)
            record = drill.record("d1", "b1", 5)
            self.assertEqual(record["status"], "未送")
            gaps = call(drill.base, "/console/gaps")[1]
            self.assertEqual(gaps["gaps"], [])
            self.assertEqual([item["event"] for item in gaps["history"]],
                             ["登记缺口", "缺口复核"])

            drill.advance(5)
            record = drill.record("d1", "b1", 5)
            self.assertEqual(record["status"], "已交接")
            sends = drill.commands("send")
            self.assertEqual(len(sends), 1)
            self.assertEqual(sends[0]["target"], "g2")
            self.assertEqual(sends[0]["params"]["frames"], [["d1", "b1", 5]])


class FairnessTests(unittest.TestCase):
    """连续急报时，按站点约定给可用的补送留出机会。"""

    def test_archive_gets_chance_within_three_windows(self):
        site = station({"g1": {"retention_bytes": 10000, "sensors": ["d1"],
                               "links": ["g1-main"]}})
        events = [
            frame("g1", "d1", "b1", 1, 0, 100, "archive", {"depth_mm": 5}, at=0),
            frame("g1", "d1", "b1", 11, 1, 120, "alarm",
                  {"incident": "w-1", "phase": "trigger", "ordinal": 1,
                   "depth_mm": 150}, at=1),
            link("g1", "g1-main", "up", 150, 5, at=2),
            frame("g1", "d1", "b1", 12, 3, 120, "alarm",
                  {"incident": "w-1", "phase": "update", "ordinal": 2,
                   "depth_mm": 160}, at=3),
            link("g1", "g1-main", "up", 150, 9, at=6),
            frame("g1", "d1", "b1", 13, 7, 120, "alarm",
                  {"incident": "w-1", "phase": "update", "ordinal": 3,
                   "depth_mm": 165}, at=7),
            link("g1", "g1-main", "up", 150, 14, at=10),
            link("g1", "g1-main", "up", 150, 20, at=15),
        ]
        with tempfile.TemporaryDirectory() as root:
            case = write_case(root, site, events)
            drill = Drill(case)
            self.addCleanup(drill.close)

            drill.advance(3)
            drill.advance(5)
            drill.advance(7)
            sends = drill.commands("send")
            self.assertEqual([send["params"]["frames"] for send in sends], [
                [["d1", "b1", 11]],
                [["d1", "b1", 12]],
                [["d1", "b1", 1]],
            ])

            drill.advance(8)
            sends = drill.commands("send")
            self.assertEqual(sends[-1]["params"]["frames"], [["d1", "b1", 13]])


class ReloadTests(unittest.TestCase):
    """换一套站点配置和设备记录后继续接入。"""

    def test_reload_swaps_site_and_continues(self):
        drill = Drill(CASES)
        self.addCleanup(drill.close)
        drill.advance(22)
        self.assertEqual(call(drill.base, "/console/state")[1]["station"],
                         "storm-drain-12")

        with peer(CONTINUED) as second:
            status, swapped = call(drill.base, "/console/reload", {"peer": second})
            self.assertEqual((status, swapped["station"]), (200, "storm-drain-13"))
            state = call(drill.base, "/console/state")[1]
            self.assertEqual((state["cursor"], state["records"]), (0, 0))

            call(second, "/advance", {"through": 8})
            call(drill.base, "/console/poll", {})

        state = call(drill.base, "/console/state")[1]
        self.assertEqual(state["station"], "storm-drain-13")
        self.assertEqual(state["records"], 3)

        commands = call(drill.base, "/console/commands")[1]["commands"]
        sends = [entry for entry in commands if entry["operation"] == "send"]
        self.assertEqual([entry["frames"] for entry in sends], [
            [["d1", "c1", 1]],
            [["d1", "c1", 2]],
            [["d1", "c1", 3]],
            [["d1", "c1", 3], ["d1", "c1", 1]],
        ])
        releases = [entry for entry in commands if entry["operation"] == "release"]
        self.assertEqual([entry["frames"] for entry in releases], [[["d1", "c1", 2]]])

        record = drill.record("d1", "c1", 2)
        self.assertEqual(record["status"], "已交接")
        self.assertEqual(record["released_on"], ["g1"])

        (entry,) = drill.followups()
        self.assertEqual(entry["incident"], "pool-1")
        self.assertEqual(entry["current"]["phase"], "clear")
        self.assertEqual(entry["todo"], "等待回传")
        self.assertEqual(entry["missing_ordinals"], [])

    def test_reload_rejects_unknown_peer(self):
        drill = Drill(CASES)
        self.addCleanup(drill.close)
        try:
            call(drill.base, "/console/reload", {"peer": "http://127.0.0.1:1"})
            self.fail("应当拒绝无法接入的模拟器")
        except HTTPError as error:
            self.assertEqual(error.code, 502)
        state = call(drill.base, "/console/state")[1]
        self.assertEqual(state["station"], "storm-drain-12")


if __name__ == "__main__":
    unittest.main()
