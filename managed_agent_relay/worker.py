"""Bridge a native managed_agents.Client into a Redis journal on a background worker."""
import hashlib
import json
import struct
import threading

from redis.exceptions import ResponseError

from managed_agents import ManagedAgentError, SubmissionUnknown
from managed_agents.protocol import TurnResult, content, reply


def encode(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def fingerprint(*fields):
    digest = hashlib.sha256()
    for value in fields:
        data = None if value is None else value.encode()
        digest.update(struct.pack(">i", -1 if data is None else len(data)))
        if data is not None:
            digest.update(data)
    return digest.hexdigest()


class RedisTurnWorker:
    def __init__(self, relay, client, binding):
        if not binding or not binding.strip():
            raise ValueError("Missing deployment binding")
        self.relay, self.client = relay, client
        self.binding = client.provider + "/" + binding

    def start(self, agent, environment, text):
        if not text or not text.strip():
            raise ValueError("Missing input text")
        self._drive(self.relay.claim(self.binding, fingerprint(agent, environment, text)), agent, environment, text)

    def recover(self):
        self._drive(self.relay.claim(self.binding))

    def _drive(self, claim, agent=None, environment=None, text=None):
        writer = claim.writer
        if not writer:
            return
        halt, lost = threading.Event(), []

        def renew():
            while not halt.wait(self.relay.lease_ms / 3000):
                try:
                    writer.renew()
                except Exception as exc:
                    lost.append(exc)
                    return

        def guard():
            if lost:
                raise lost[0]

        def finish(result):
            writer.publish("outcome", "reply", encode(result), True)

        heartbeat = threading.Thread(target=renew, daemon=True)
        heartbeat.start()
        try:
            if claim.status == "new":
                try:
                    turn = self.client.submit(agent, environment, text)
                except SubmissionUnknown as exc:
                    result = {"state": "UNKNOWN", "stopReason": "submission_unknown"}
                    if exc.session_id:
                        result["sessionId"] = exc.session_id
                    finish(result)
                    return
                except ManagedAgentError as exc:
                    finish({"state": "FAILED", "httpStatus": exc.status})
                    return
                writer.bind(encode({k: turn.get(k) for k in ("sessionId", "inputId")}))
            elif not claim.reference or "TURN_LOOKUP" not in self.client.capabilities:
                finish(reply("UNKNOWN", reason="upstream_recovery_unavailable"))
                return
            else:
                turn = json.loads(claim.reference)
            if turn.get("initialReply") and turn["initialReply"]["state"] != "RUNNING":
                finish(turn["initialReply"])
                return
            if "SESSION_EVENTS" in self.client.capabilities:
                reducer = TurnResult(turn.get("inputId"))
                try:
                    with self.client.replay_and_stream(turn["sessionId"]) as frames:
                        for frame in frames:
                            guard()
                            e = frame["event"]
                            if not e:
                                continue
                            fresh = e["id"] not in reducer.seen
                            reducer.accept(e)
                            if fresh and reducer.started and e["type"] == "agent.message" and e["id"] in reducer.seen:
                                writer.publish("message:" + e["id"], "message", encode({"text": content(e["payload"].get("content"), "text")}))
                            if reducer.value["state"] != "RUNNING":
                                finish(reducer.value)
                                return
                except ManagedAgentError as exc:
                    if 0 < exc.status < 500:
                        raise
            while True:
                guard()
                result = self.client.await_turn(turn, 2)
                if result["state"] != "RUNNING":
                    finish(result)
                    return
        except ResponseError as exc:
            if str(exc).removeprefix("ERR ") not in ("STREAM_FULL", "EVENT_TOO_LARGE"):
                raise
            finish(reply("UNKNOWN", reason="relay_capacity_exceeded"))
        except ManagedAgentError as exc:
            if exc.status not in (404, 410):
                raise
            finish(reply("UNKNOWN", reason="upstream_history_unavailable"))
        finally:
            halt.set()
            heartbeat.join()
            if not lost:
                writer.release()
