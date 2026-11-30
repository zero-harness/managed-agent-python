"""Write sample provider events, take over a saved run, or serve it to an SSE reader."""
import argparse
import json
import os
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from redis import Redis
from managed_agent_relay import RedisRunRelay


def produce(run, mode):
    claim = run.claim("example/v1", None if mode == "recover" else "hello-v1")
    if claim.writer is None:
        return
    writer = claim.writer
    try:
        if claim.status == "new":
            # Replace this fixture with submit-once, then immediately bind its receipt.
            writer.bind("sample-session")
        elif claim.reference != "sample-session":
            writer.publish("outcome", "reply", '{"state":"UNKNOWN"}', True)
            return
        # The same IDs and encoded bytes are safe to replay from upstream history.
        writer.publish("message:1", "message", '{"text":"hello"}')
        if mode != "pause":
            writer.publish("outcome", "reply", '{"state":"COMPLETED","text":"hello"}', True)
    finally:
        writer.release()


def serve(run, port):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path != "/events":
                return self.send_error(404)
            cursor = self.headers.get("Last-Event-ID", "0-0")
            try:
                page = run.read(cursor)
            except Exception:
                return self.send_error(409, "Run or cursor unavailable")
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.end_headers()
            try:
                while True:
                    for entry in page.entries:
                        data = json.dumps(json.loads(entry.data), ensure_ascii=False)
                        frame = f"id: {entry.id}\nevent: {entry.type}\ndata: {data}\n\n"
                        self.wfile.write(frame.encode())
                        cursor = entry.id
                    self.wfile.flush()
                    if page.closed:
                        break
                    time.sleep(0.25)
                    page = run.read(cursor)
            except (BrokenPipeError, ConnectionResetError):
                pass  # Disconnecting this reader does not cancel the producer.

    ThreadingHTTPServer(("127.0.0.1", port), Handler).serve_forever()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["write", "pause", "recover", "read", "serve"])
    parser.add_argument("run_id")
    parser.add_argument("--after", default="0-0")
    parser.add_argument("--port", type=int, default=8080)
    args = parser.parse_args()
    with Redis.from_url(os.environ.get("REDIS_URL", "redis://127.0.0.1:6379"), decode_responses=True) as redis:
        run = RedisRunRelay(redis, "example", args.run_id)
        if args.mode == "serve":
            serve(run, args.port)
        elif args.mode == "read":
            for entry in run.read(args.after).entries:
                print(json.dumps(vars(entry)))
        else:
            produce(run, args.mode)
