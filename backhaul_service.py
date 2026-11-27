"""回传联调服务：办理未送、在途及已交接的观测，并回答操作台查询。

服务轮询站点模拟器（device_peer.py）公布的 link、frame、attempt、durable、
overwrite、handled 消息，按站点资料向设备台下达 send 与 release 命令，
并在本机回环地址提供操作台接口：

- 现在该跟进哪条积水报告（当前报告、缺失的前情、值班员处置进度）；
- 某段材料卡在链路、待收确认还是已从站点覆盖（该等补传还是派人现场取证）；
- 再也补不齐的探头序列段，以及找到另一网关副本或机房回执后的重新核定。

记录身份取自探头、启动代次和帧序，与哪台网关送来无关。
"""

import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import threading
from urllib.error import URLError
from urllib.parse import parse_qs, urlsplit
from urllib.request import Request, urlopen

DEFAULT_CONSOLE_PORT = 8090


def frame_key(sensor, boot, seq):
    """记录身份：探头、启动代次、帧序，与送达的网关无关。"""
    return (str(sensor), str(boot), int(seq))


class Record:
    """一条观测的投递台账：副本分布、发送尝试、机房回执。"""

    def __init__(self, key):
        self.key = key
        self.size = None
        self.priority = "archive"
        self.sample_s = None
        self.payload = None
        self.held_by = set()
        self.overwritten_on = set()
        self.released_on = set()
        self.attempts = []
        self.durable_ref = None
        self.durable_at = None


class Window:
    """一次链路可用窗口：额度、有效期与常规记录机会的台账。"""

    def __init__(self, gateway, link, cursor, at, quota, through_s):
        self.gateway = gateway
        self.link = link
        self.id = (gateway, link, cursor)
        self.opened_at = at
        self.quota = quota
        self.through_s = through_s
        self.used = 0
        self.closed = False
        self.archive_possible = False
        self.archive_offered = False
        self.counted = False

    def remaining(self):
        return self.quota - self.used

    def open_at(self, now):
        return not self.closed and now <= self.through_s and self.remaining() > 0


class Incident:
    """一起积水报告的相位台账：触发、更新、解除按 ordinal 递增。"""

    def __init__(self, ident):
        self.id = ident
        self.phases = {}
        self.handled = {}

    def current_ordinal(self):
        return max(self.phases) if self.phases else None

    def missing_ordinals(self):
        current = self.current_ordinal()
        if current is None:
            return []
        return [ordinal for ordinal in range(1, current + 1) if ordinal not in self.phases]


class BackhaulService:
    """回传控制器：消费模拟器消息，调度发送与回收，维护操作台台账。"""

    VERDICTS = {
        "已交接": "机房可按原帧取回，无需现场取证",
        "在途": "卡在链路上，等待本次发送结果",
        "未送": "卡在站点队列，等待链路窗口",
        "待补传": "曾发送未获回执且站点仍有副本，将在下一窗口补传",
        "待收确认": "站点副本已覆盖，只剩未确认的发送记录，等待机房回执",
        "已丢失": "站点副本已覆盖且从未妥投，请派人现场取证",
    }

    def __init__(self, peer):
        self.lock = threading.RLock()
        self.reset(peer)

    def reset(self, peer):
        """换一套站点配置和设备记录；取不到新站点资料时保留原状。"""
        base = peer.rstrip("/")
        station = self.fetch(base, "/station")
        if not isinstance(station, dict) or not isinstance(station.get("gateways"), dict):
            raise ValueError("站点资料不完整")
        with self.lock:
            self.peer = base
            self.station = station
            self.cursor = 0
            self.now = 0
            self.records = {}
            self.incidents = {}
            self.windows = {}
            self.receipts = []
            self.peer_attempts = {}
            self.commands = []
            self.commands_by_ref = {}
            self.ref_seq = 0
            self.archive_debt = 0
            self.lost = set()
            self.gap_log = []
            self.last_error = None

    @staticmethod
    def fetch(base, path, payload=None):
        body = None if payload is None else json.dumps(payload).encode("utf-8")
        request = Request(base + path, data=body)
        with urlopen(request, timeout=5) as response:
            return json.load(response)

    def poll_once(self):
        """向站点模拟器取一轮新消息，返回处理条数。"""
        processed = 0
        with self.lock:
            while True:
                try:
                    page = self.fetch(self.peer, f"/events?after={self.cursor}&limit=500")
                except (URLError, OSError, ValueError) as error:
                    self.last_error = f"轮询失败：{error}"
                    break
                events = page.get("events", [])
                for event in events:
                    self.apply(event)
                self.cursor = page.get("next", self.cursor)
                processed += len(events)
                if len(events) < 500:
                    break
            if processed:
                self.last_error = None
        return processed

    def poll_loop(self, interval, stop):
        while not stop.wait(interval):
            try:
                self.poll_once()
            except Exception as error:  # 轮询线程不能因一次异常终止联调
                with self.lock:
                    self.last_error = f"轮询异常：{error}"

    # ---- 消息入账 ----

    def apply(self, event):
        at = event["at"]
        self.now = max(self.now, at)
        kind = event["kind"]
        fields = event["fields"]
        cursor = event["cursor"]
        if kind == "link":
            self.apply_link(fields, cursor, at)
        elif kind == "frame":
            self.apply_frame(fields, at)
        elif kind == "attempt":
            self.apply_attempt(fields, at)
        elif kind == "durable":
            self.apply_durable(fields, cursor, at)
        elif kind == "overwrite":
            self.apply_overwrite(fields, at)
        elif kind == "handled":
            self.apply_handled(fields, at)
        self.count_windows()
        self.plan_all()
        self.sweep_retention()

    def apply_link(self, fields, cursor, at):
        gateway, link, state = fields["gateway"], fields["link"], fields["state"]
        if state == "up":
            window = Window(gateway, link, cursor, at,
                            int(fields.get("bytes", 0)), int(fields.get("through_s", at)))
            self.windows[window.id] = window
        elif state == "down":
            for window in self.windows.values():
                if window.gateway == gateway and window.link == link:
                    window.closed = True

    def apply_frame(self, fields, at):
        key = frame_key(fields["sensor"], fields["boot"], fields["seq"])
        record = self.records.setdefault(key, Record(key))
        record.size = int(fields["size"])
        record.priority = fields.get("priority", "archive")
        record.sample_s = fields.get("sample_s")
        record.payload = fields.get("payload") or {}
        gateway = fields["gateway"]
        record.held_by.add(gateway)
        record.overwritten_on.discard(gateway)
        if key in self.lost:
            self.lost.discard(key)
            self.gap_log.append({"frame": list(key), "at": at, "event": "缺口复核",
                                 "resolution": f"网关 {gateway} 重新提供副本"})
        payload = record.payload
        incident = payload.get("incident")
        if incident:
            ordinal = int(payload.get("ordinal", 0))
            book = self.incidents.setdefault(incident, Incident(incident))
            book.phases[ordinal] = {"phase": payload.get("phase", "trigger"), "key": key,
                                    "depth_mm": payload.get("depth_mm"),
                                    "sample_s": record.sample_s, "at": at}

    def apply_attempt(self, fields, at):
        ref = fields["ref"]
        state = fields["state"]
        command = self.commands_by_ref.get(ref)
        if command and command["operation"] == "send":
            for key in command["frames"]:
                record = self.records.get(key)
                if record is None:
                    continue
                for attempt in record.attempts:
                    if attempt["ref"] == ref and attempt["outcome"] is None:
                        attempt["outcome"] = state
                self.assess_loss(record, at)
        else:
            # 对端历史请求：超时不证明对端没有收到，留待回执对账。
            self.peer_attempts[ref] = {"gateway": fields["gateway"], "link": fields["link"],
                                       "state": state, "at": at, "landed": None}

    def apply_durable(self, fields, cursor, at):
        ref = fields["ref"]
        frames = [frame_key(*item) for item in fields["frames"]]
        self.receipts.append({"ref": ref, "frames": [list(key) for key in frames],
                              "at": at, "cursor": cursor})
        for key in frames:
            record = self.records.setdefault(key, Record(key))
            record.durable_ref = ref
            record.durable_at = at
            if key in self.lost:
                self.lost.discard(key)
                self.gap_log.append({"frame": list(key), "at": at, "event": "缺口复核",
                                     "resolution": f"机房回执 {ref} 确认持久"})
        attempt = self.peer_attempts.get(ref)
        if attempt is not None:
            attempt["landed"] = True
        command = self.commands_by_ref.get(ref)
        if command:
            for key in command["frames"]:
                record = self.records.get(key)
                if record is None:
                    continue
                for item in record.attempts:
                    if item["ref"] == ref and item["outcome"] is None:
                        item["outcome"] = "delivered"

    def apply_overwrite(self, fields, at):
        for item in fields["frames"]:
            key = frame_key(*item)
            record = self.records.setdefault(key, Record(key))
            record.overwritten_on.add(fields["gateway"])
            record.held_by.discard(fields["gateway"])
            self.assess_loss(record, at)

    def apply_handled(self, fields, at):
        book = self.incidents.setdefault(fields["incident"], Incident(fields["incident"]))
        book.handled[int(fields["ordinal"])] = {"desk": fields.get("desk"), "at": at}

    def assess_loss(self, record, at):
        """站点副本归零且从未妥投时登记缺口；仍有未确认的发送则等待回执。"""
        key = record.key
        if key in self.lost or record.durable_ref or record.held_by:
            return
        if self.pending_confirmation(record):
            return
        self.lost.add(key)
        self.gap_log.append({"frame": list(key), "at": at, "event": "登记缺口",
                             "cause": "站点副本已覆盖且从未妥投"})

    @staticmethod
    def pending_confirmation(record):
        return any(attempt["outcome"] in (None, "timeout") for attempt in record.attempts)

    # ---- 调度 ----

    def count_windows(self):
        """结算已关闭窗口：连续未给常规记录机会的窗口要记账。"""
        for window in self.windows.values():
            if window.counted or window.open_at(self.now):
                continue
            window.counted = True
            if window.archive_offered:
                self.archive_debt = 0
            elif window.archive_possible:
                self.archive_debt += 1

    def plan_all(self):
        preference = self.station.get("link_preference", [])

        def rank(window):
            for index, token in enumerate(preference):
                if window.link.endswith(token):
                    return index
            return len(preference)

        open_windows = sorted((w for w in self.windows.values() if w.open_at(self.now)),
                              key=lambda w: (rank(w), w.id[2]))
        for window in open_windows:
            self.plan_window(window)

    def plan_window(self, window):
        gateway = window.gateway
        candidates = []
        for record in self.records.values():
            if gateway not in record.held_by or record.durable_ref or record.size is None:
                continue
            if record.size > window.remaining():
                continue
            if any(attempt["window"] == window.id for attempt in record.attempts):
                continue
            if self.in_flight_elsewhere(record, window):
                continue
            candidates.append(record)
        if not candidates:
            return
        archives = [record for record in candidates if record.priority == "archive"]
        if archives:
            window.archive_possible = True
        ordered = []
        threshold = max(1, int(self.station.get("archive_window_count", 3))) - 1
        if archives and self.archive_debt >= threshold:
            # 连续急报之下，按站点约定给最早未交接的常规记录留一次机会。
            ordered.append(min(archives, key=self.sample_order))
        ordered += sorted((record for record in candidates if record not in ordered),
                          key=self.send_order)
        chosen = []
        remaining = window.remaining()
        for record in ordered:
            if record.size <= remaining:
                chosen.append(record)
                remaining -= record.size
        if not chosen:
            return
        ref = self.issue("send", gateway,
                         {"link": window.link, "frames": [list(record.key) for record in chosen]})
        if ref is None:
            return
        window.used += sum(record.size for record in chosen)
        if any(record.priority == "archive" for record in chosen):
            window.archive_offered = True
        for record in chosen:
            record.attempts.append({"ref": ref, "gateway": gateway, "link": window.link,
                                    "window": window.id, "at": self.now, "outcome": None})

    def in_flight_elsewhere(self, record, window):
        for attempt in record.attempts:
            if attempt["outcome"] is not None or attempt["window"] == window.id:
                continue
            other = self.windows.get(attempt["window"])
            if other is not None and other.open_at(self.now):
                return True
        return False

    @staticmethod
    def sample_order(record):
        sample = record.sample_s if record.sample_s is not None else -1
        return (sample, record.key)

    def send_order(self, record):
        priority = self.station.get("priority", {})
        rank = -int(priority.get(record.priority, 0))
        resent = 1 if record.attempts else 0
        sample = record.sample_s if record.sample_s is not None else -1
        return (rank, resent, sample, record.key)

    def sweep_retention(self):
        """按站点约定回收：仅限机房回执确认可按原帧取回的记录。"""
        for gateway, config in self.station.get("gateways", {}).items():
            limit = config.get("retention_bytes")
            if limit is None:
                continue
            held = [record for record in self.records.values()
                    if gateway in record.held_by and record.size is not None]
            total = sum(record.size for record in held)
            if total <= limit:
                continue
            chosen = []
            for record in sorted((r for r in held if r.durable_ref), key=self.sample_order):
                if total <= limit:
                    break
                chosen.append(record)
                total -= record.size
            if not chosen:
                continue
            ref = self.issue("release", gateway,
                             {"frames": [list(record.key) for record in chosen]})
            if ref is None:
                continue
            for record in chosen:
                record.held_by.discard(gateway)
                record.released_on.add(gateway)

    def issue(self, operation, target, params):
        self.ref_seq += 1
        ref = f"svc-{self.ref_seq:04d}"
        command = {"target": target, "operation": operation, "ref": ref, "params": params}
        try:
            self.fetch(self.peer, "/commands", command)
        except (URLError, OSError, ValueError) as error:
            self.last_error = f"命令 {ref} 未送达设备台：{error}"
            return None
        frames = [frame_key(*item) for item in params.get("frames", [])]
        entry = {"ref": ref, "operation": operation, "target": target,
                 "frames": frames, "params": params, "at": self.now}
        self.commands.append(entry)
        self.commands_by_ref[ref] = entry
        return ref

    # ---- 操作台台账 ----

    def primary_status(self, record):
        if record.durable_ref:
            return "已交接"
        for attempt in record.attempts:
            if attempt["outcome"] is None:
                window = self.windows.get(attempt["window"])
                if window is not None and window.open_at(self.now):
                    return "在途"
        if record.held_by:
            return "未送" if not record.attempts else "待补传"
        if self.pending_confirmation(record):
            return "待收确认"
        return "已丢失"

    def record_detail(self, key):
        record = self.records.get(key)
        if record is None:
            return None
        status = self.primary_status(record)
        detail = {
            "frame": list(key),
            "sensor": key[0],
            "boot": key[1],
            "seq": key[2],
            "status": status,
            "verdict": self.VERDICTS[status],
            "size": record.size,
            "priority": record.priority,
            "sample_s": record.sample_s,
            "payload": record.payload,
            "held_by": sorted(record.held_by),
            "overwritten_on": sorted(record.overwritten_on),
            "released_on": sorted(record.released_on),
            "attempts": [{"ref": a["ref"], "gateway": a["gateway"], "link": a["link"],
                          "at": a["at"], "outcome": a["outcome"]} for a in record.attempts],
            "durable": ({"ref": record.durable_ref, "at": record.durable_at}
                        if record.durable_ref else None),
        }
        payload = record.payload or {}
        if payload.get("incident"):
            detail["incident"] = {"id": payload["incident"], "phase": payload.get("phase"),
                                  "ordinal": payload.get("ordinal")}
        return detail

    def record_list(self, status=None):
        details = [self.record_detail(key) for key in sorted(self.records)]
        if status:
            details = [detail for detail in details if detail["status"] == status]
        return details

    def followups(self):
        """现在该跟进哪条积水报告：当前报告、缺失前情、处置进度。"""
        entries = []
        for book in self.incidents.values():
            current_ordinal = book.current_ordinal()
            if current_ordinal is None:
                continue
            current = book.phases[current_ordinal]
            record = self.records.get(current["key"])
            delivery = self.primary_status(record) if record else "已丢失"
            handled_through = max(book.handled, default=0)
            if current_ordinal <= handled_through:
                todo = "无需跟进"
            elif record is not None and record.durable_ref:
                todo = "desk待处置"
            else:
                todo = "等待回传"
            entries.append({
                "incident": book.id,
                "todo": todo,
                "current": {"phase": current["phase"], "ordinal": current_ordinal,
                            "depth_mm": current["depth_mm"], "sample_s": current["sample_s"],
                            "frame": list(current["key"]), "delivery": delivery},
                "missing_ordinals": book.missing_ordinals(),
                "handled_through": handled_through,
                "handled": {str(ordinal): dict(note) for ordinal, note
                            in sorted(book.handled.items())},
            })
        todo_rank = {"desk待处置": 0, "等待回传": 1, "无需跟进": 2}
        entries.sort(key=lambda entry: (
            todo_rank[entry["todo"]],
            0 if entry["current"]["phase"] != "clear" else 1,
            entry["current"]["sample_s"] if entry["current"]["sample_s"] is not None else 0,
            entry["incident"]))
        return entries

    def gaps(self):
        """再也补不齐的探头序列段，以及重新核定的经过。"""
        grouped = {}
        for sensor, boot, seq in sorted(self.lost):
            grouped.setdefault((sensor, boot), []).append(seq)
        spans = []
        for (sensor, boot), seqs in sorted(grouped.items()):
            ranges = []
            for seq in seqs:
                if ranges and seq == ranges[-1][1] + 1:
                    ranges[-1][1] = seq
                else:
                    ranges.append([seq, seq])
            spans.append({"sensor": sensor, "boot": boot, "ranges": ranges,
                          "count": len(seqs)})
        return {"gaps": spans, "history": self.gap_log}

    def command_list(self):
        return [{"ref": command["ref"], "operation": command["operation"],
                 "target": command["target"], "at": command["at"],
                 "frames": [list(key) for key in command["frames"]],
                 "params": command["params"]} for command in self.commands]

    def state(self):
        counts = {}
        for record in self.records.values():
            status = self.primary_status(record)
            counts[status] = counts.get(status, 0) + 1
        return {
            "station": self.station.get("id"),
            "peer": self.peer,
            "cursor": self.cursor,
            "now": self.now,
            "records": len(self.records),
            "by_status": counts,
            "incidents": len(self.incidents),
            "open_windows": [{"gateway": w.gateway, "link": w.link,
                              "remaining": w.remaining(), "through_s": w.through_s}
                             for w in self.windows.values() if w.open_at(self.now)],
            "archive_window_count": int(self.station.get("archive_window_count", 3)),
            "archive_debt": self.archive_debt,
            "lost": len(self.lost),
            "commands": len(self.commands),
            "last_error": self.last_error,
        }


INDEX = {
    "GET /console/state": "站点、游标、各状态记录数与在开的链路窗口",
    "GET /console/followups": "现在该跟进哪条积水报告（当前报告、缺失前情、处置进度）",
    "GET /console/records": "全部观测的投递台账，可用 ?status= 过滤",
    "GET /console/records/<探头>/<启动代次>/<帧序>": "单段材料卡在链路、待收确认还是已从站点覆盖",
    "GET /console/gaps": "再也补不齐的探头序列段及重新核定记录",
    "GET /console/commands": "本服务已下达的发送与回收命令",
    "GET /console/receipts": "机房回执与对端历史请求的对账",
    "POST /console/poll": "立即向站点模拟器取一轮新消息",
    "POST /console/reload": "换一套站点配置和设备记录，正文 {\"peer\": \"http://...\"}",
}


class ConsoleServer(ThreadingHTTPServer):
    """回传联调操作台。"""

    daemon_threads = True

    def __init__(self, address, service):
        self.service = service
        super().__init__(address, ConsoleHandler)


class ConsoleHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass

    def respond(self, status, value):
        encoded = json.dumps(value, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)

    def read_object(self):
        length = int(self.headers.get("Content-Length", "0"))
        if not 1 <= length <= 1024 * 1024:
            raise ValueError
        payload = json.loads(self.rfile.read(length))
        if not isinstance(payload, dict):
            raise ValueError
        return payload

    def do_GET(self):
        request = urlsplit(self.path)
        service = self.server.service
        with service.lock:
            if request.path == "/":
                self.respond(200, {"service": "回传联调操作台", "endpoints": INDEX})
                return
            if request.path == "/console/state":
                self.respond(200, service.state())
                return
            if request.path == "/console/followups":
                self.respond(200, {"followups": service.followups()})
                return
            if request.path == "/console/records":
                status = parse_qs(request.query).get("status", [None])[0]
                self.respond(200, {"records": service.record_list(status)})
                return
            if request.path.startswith("/console/records/"):
                parts = request.path[len("/console/records/"):].split("/")
                detail = None
                if len(parts) == 3:
                    try:
                        detail = service.record_detail(
                            frame_key(parts[0], parts[1], int(parts[2])))
                    except (TypeError, ValueError):
                        detail = None
                if detail is None:
                    self.respond(404, {"error": "没有这段材料的台账"})
                    return
                self.respond(200, detail)
                return
            if request.path == "/console/gaps":
                self.respond(200, service.gaps())
                return
            if request.path == "/console/commands":
                self.respond(200, {"commands": service.command_list()})
                return
            if request.path == "/console/receipts":
                self.respond(200, {"receipts": service.receipts,
                                   "peer_attempts": service.peer_attempts})
                return
            self.respond(404, {"error": "没有这个接口"})

    def do_POST(self):
        request = urlsplit(self.path)
        try:
            payload = self.read_object()
        except (ValueError, UnicodeError):
            self.respond(400, {"error": "请求应为有效的 JSON 对象"})
            return
        service = self.server.service
        if request.path == "/console/poll":
            processed = service.poll_once()
            with service.lock:
                cursor = service.cursor
            self.respond(200, {"processed": processed, "cursor": cursor})
            return
        if request.path == "/console/reload":
            peer = payload.get("peer")
            if not isinstance(peer, str) or not peer.startswith("http"):
                self.respond(400, {"error": "需要 peer 指向新的站点模拟器"})
                return
            try:
                service.reset(peer)
            except (URLError, OSError, ValueError) as error:
                self.respond(502, {"error": f"无法接入新的站点模拟器：{error}"})
                return
            self.respond(200, {"station": service.station.get("id"), "peer": service.peer})
            return
        self.respond(404, {"error": "没有这个接口"})


def main():
    parser = argparse.ArgumentParser(description="回传联调服务")
    commands = parser.add_subparsers(dest="mode", required=True)
    serve = commands.add_parser("serve")
    serve.add_argument("--peer", required=True, help="站点模拟器地址，如 http://127.0.0.1:8076")
    serve.add_argument("--port", type=int, default=DEFAULT_CONSOLE_PORT)
    serve.add_argument("--interval", type=float, default=1.0, help="自动轮询间隔秒，0 表示只手动轮询")
    args = parser.parse_args()
    service = BackhaulService(args.peer)
    with ConsoleServer(("127.0.0.1", args.port), service) as console:
        stop = threading.Event()
        if args.interval > 0:
            worker = threading.Thread(target=service.poll_loop,
                                      args=(args.interval, stop), daemon=True)
            worker.start()
        print(f"操作台已就绪，端口 {console.server_port}，站点 {service.station.get('id')}",
              flush=True)
        try:
            console.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            stop.set()


if __name__ == "__main__":
    main()
