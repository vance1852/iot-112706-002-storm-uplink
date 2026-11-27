"""读取现场模拟资料并在回环地址提供设备观察与命令收件。"""

import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
from threading import Lock
from urllib.parse import parse_qs, urlsplit


CASES = Path(__file__).with_name("observations")


def load_case(path):
    """读取一次演练的站点资料和原始消息，保留文件中的到达次序。"""
    with (path / "station.json").open(encoding="utf-8") as stream:
        station = json.load(stream)
    with (path / "wire.ndjson").open(encoding="utf-8") as stream:
        events = [json.loads(line) for line in stream if line.strip()]
    if not isinstance(station, dict):
        raise ValueError("站点资料应为对象")
    for index, event in enumerate(events, 1):
        if not isinstance(event, dict) or event.get("cursor") != index:
            raise ValueError(f"第 {index} 条消息的游标与实际位置不符")
        if not all(key in event for key in ("at", "source", "kind", "fields")):
            raise ValueError(f"第 {index} 条消息的信封不完整")
        if not isinstance(event["fields"], dict) or type(event["at"]) is not int:
            raise ValueError(f"第 {index} 条消息的时间或字段格式不正确")
    return station, events


class ObservationPeer(ThreadingHTTPServer):
    """可由演练人员逐批放出消息的设备侧接口。"""

    daemon_threads = True

    def __init__(self, address, path):
        self.station, self.events = load_case(path)
        self.released = 0
        self.commands = []
        self.lock = Lock()
        super().__init__(address, PeerHandler)


class PeerHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass

    def respond(self, status, value):
        encoded = json.dumps(value, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)

    def do_GET(self):
        request = urlsplit(self.path)
        if request.path == "/station":
            self.respond(200, self.server.station)
            return
        with self.server.lock:
            if request.path == "/commands":
                self.respond(200, {"commands": self.server.commands})
            elif request.path == "/events":
                query = parse_qs(request.query)
                try:
                    after = int(query.get("after", ["0"])[0])
                    limit = int(query.get("limit", ["100"])[0])
                    if after < 0 or not 1 <= limit <= 500:
                        raise ValueError
                except ValueError:
                    self.respond(400, {"error": "游标或读取数量无效"})
                    return
                end = min(after + limit, self.server.released)
                events = self.server.events[after:end] if after < end else []
                self.respond(200, {"events": events, "next": events[-1]["cursor"] if events else after})
            else:
                self.respond(404, {"error": "没有这个接口"})

    def read_object(self):
        length = int(self.headers.get("Content-Length", "0"))
        if not 1 <= length <= 1024 * 1024:
            raise ValueError
        payload = json.loads(self.rfile.read(length))
        if not isinstance(payload, dict):
            raise ValueError
        return payload

    def do_POST(self):
        try:
            payload = self.read_object()
        except (ValueError, UnicodeError):
            self.respond(400, {"error": "请求应为有效的 JSON 对象"})
            return
        with self.server.lock:
            if self.path == "/advance":
                through = payload.get("through")
                if type(through) is not int or not self.server.released <= through <= len(self.server.events):
                    self.respond(400, {"error": "公布位置超出可用范围或倒退"})
                    return
                self.server.released = through
                self.respond(200, {"through": through})
            elif self.path == "/commands":
                if not all(isinstance(payload.get(name), str) and payload[name]
                           for name in ("target", "operation", "ref")):
                    self.respond(400, {"error": "缺少设备、动作或业务引用"})
                    return
                self.server.commands.append(payload)
                self.respond(202, {"receipt": len(self.server.commands), "ref": payload["ref"]})
            else:
                self.respond(404, {"error": "没有这个接口"})


def main():
    parser = argparse.ArgumentParser(description="现场模拟设备接口")
    commands = parser.add_subparsers(dest="mode", required=True)
    for mode in ("inspect", "serve"):
        command = commands.add_parser(mode)
        command.add_argument("--case", type=Path, default=CASES)
        if mode == "serve":
            command.add_argument("--port", type=int, default=8076)
    args = parser.parse_args()
    if args.mode == "inspect":
        station, events = load_case(args.case)
        print(json.dumps({"station": station["id"], "records": len(events), "kinds": sorted(
            {event["kind"] for event in events})}, ensure_ascii=False))
        return
    with ObservationPeer(("127.0.0.1", args.port), args.case) as peer:
        print(f"设备端已就绪，端口 {peer.server_port}", flush=True)
        try:
            peer.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
