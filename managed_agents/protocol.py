"""Endpoint binding and normalized turn state for native provider adapters."""
import re
from urllib.parse import urlsplit

HOSTS = {
    "api.anthropic.com": ("anthropic", "/v1"), "api.moonshot.cn": ("kimi", "/v1"),
    "api.catpaw.meituan.com": ("catpaw", "/v1"), "api.openai.com": ("openai", "/v1"),
    "generativelanguage.googleapis.com": ("google", "/v1beta"), "api.qoder.com": ("qoder", "/api/v1/cloud"),
    "agent-api.bigmodel.cn": ("zhipu", "/api/agent/managed/v1"), "ark.cn-beijing.volces.com": ("ark", "/api/v3"),
}
SESSION = {"anthropic", "kimi", "zhipu", "catpaw", "ark", "qoder", "bailian"}


def binding(endpoint, provider):
    if not isinstance(endpoint, str) or re.search(r"[\s\\?#@%]", endpoint):
        raise ValueError("Invalid endpoint")
    u = urlsplit(endpoint)
    if not u.hostname or not re.fullmatch(r"(/[A-Za-z0-9_-]+)*/?", u.path):
        raise ValueError("Invalid endpoint")
    local = u.hostname in {"localhost", "::1", "127.0.0.1"}
    if not (u.scheme == "https" or (u.scheme == "http" and local)):
        raise ValueError("Expected HTTPS or loopback")
    path = u.path.rstrip("/")
    known = HOSTS.get(u.hostname)
    if re.fullmatch(r"ws[-_][a-z0-9-]+\.cn-beijing\.maas\.aliyuncs\.com", u.hostname):
        known = ("bailian", "/api/v1/agentstudio")
    elif re.fullmatch(r"bedrock-agentcore\.[a-z0-9-]+\.amazonaws\.com(\.cn)?", u.hostname):
        known = ("aws", "")
    elif re.fullmatch(r"[a-z0-9-]+\.services\.ai\.azure\.com", u.hostname):
        if not re.fullmatch(r"/api/projects/[^/]+/agents/[^/]+/endpoint/protocols/openai", path):
            raise ValueError("Expected an agent-scoped Foundry endpoint")
        known = ("microsoft", path)
    selected = provider.lower() if provider else None
    if known:
        name, expected = known
        if selected not in (None, name) or u.port not in (None, 443):
            raise ValueError("Provider or port conflicts with official endpoint")
        if path not in ("", expected) and not (name == "zhipu" and path == "/api/agent/managed"):
            raise ValueError("Invalid API base path")
        selected, path = name, expected
    elif selected not in SESSION | {"google", "aws", "microsoft", "openai"}:
        raise ValueError("Specify the gateway protocol")
    if selected in {"kimi", "anthropic"} and not path.endswith("/v1"):
        path += "/v1"
    return selected, u._replace(path=path).geturl()


def reply(state, text="", reason="", ids=()):
    return dict(state=state, text=text, stopReason=reason, blockingEventIds=list(ids))


def content(blocks, kind):
    return "".join(b.get("text", "") for b in (blocks or ()) if b.get("type") == kind)


def assistant(items):
    return "".join(content(i.get("content", []), "output_text") for i in items
                   if i.get("role") == "assistant" and i.get("type") == "message")


def decode_response(provider, obj):
    status = obj.get("status", "")
    state = {"completed": "COMPLETED", "queued": "RUNNING", "in_progress": "RUNNING", "running": "RUNNING",
             "requires_action": "NEEDS_ACTION", "requires_input": "NEEDS_ACTION", "failed": "FAILED",
             "incomplete": "FAILED", "canceled": "TERMINATED", "cancelled": "TERMINATED"}.get(status, "UNKNOWN")
    if provider == "google":
        steps = obj.get("steps", [])
        text = "".join(content(s.get("content", []), "text") for s in steps if s.get("type") == "model_output")
        answered = {s.get("call_id") for s in steps if s.get("type") == "function_result"}
        ids = dict.fromkeys(s["id"] for s in steps if s.get("type") == "function_call" and s.get("id") and s["id"] not in answered)
        return reply(state, text, status, ids if state == "NEEDS_ACTION" else [])
    items = obj.get("output", [])
    ids = [i.get("call_id", "") if i.get("type") == "function_call" else i.get("id", "")
           for i in items if i.get("type") in ("function_call", "mcp_approval_request")]
    if ids and state == "COMPLETED":
        return reply("NEEDS_ACTION", assistant(items), "requires_action", ids)
    return reply(state, assistant(items), status)


def event(provider, raw):
    kind = raw.get("type", "")
    payload = raw
    pending = raw.get("processed_at") is None
    if provider == "kimi":
        payload = raw.get("data", {})
        if kind == "session.status" and payload.get("status") in ("idle", "terminated", "running"):
            kind = "session.status_" + payload["status"]
    elif provider == "bailian":
        if kind == "session_status":
            payload = (raw.get("content") or [{}])[0].get("data", {})
            kind = "session.status_" + payload.get("session_status", "")
            reason = payload.get("stop_reason") or {}
            if "pending_call_ids" in reason:
                payload = {**payload, "stop_reason": {**reason, "event_ids": reason["pending_call_ids"]}}
        elif raw.get("role") == "user" and kind in ("message", "interrupt"):
            kind = "user." + kind
            pending = raw.get("status") != "completed"
        elif raw.get("role") == "assistant" and kind == "message":
            kind = "agent.message"
        elif kind == "error":
            kind = "session.error"
    return dict(id=raw.get("id"), type=kind, payload=payload, native=raw,
                pending=pending and kind in ("user.message", "user.interrupt"))


PREVIEWS = {"event_start", "event_delta", "agent.delta"}


class TurnResult:
    def __init__(self, input_id):
        self.input = input_id
        self.started = self.finished = False
        self.seen = set()
        self.value = reply("RUNNING")

    def accept(self, e):
        id_, k, p = e["id"], e["type"], e["payload"]
        if self.finished or not id_ or e["pending"] or k in PREVIEWS or id_ in self.seen:
            return
        self.seen.add(id_)
        if not self.started:
            self.started = (k == "user.message" and self.input == id_) if self.input else (
                k in {"user.message", "session.status_running", "agent.message", "session.error"})
            if not self.started:
                return
        value = self.value
        if k == "user.message":
            if self.input and self.input != id_:
                value["state"] = "UNKNOWN"
                self.finished = True
            self.input = id_
        elif k == "agent.message":
            value["text"] += content(p.get("content", []), "text")
        elif k == "session.status_running":
            self.value = reply("RUNNING", value["text"])
        elif k == "session.status_idle":
            stop = p.get("stop_reason") or {}
            reason = stop.get("type", "")
            state = {"end_turn": "COMPLETED", "requires_action": "NEEDS_ACTION", "budget_reached": "NEEDS_ACTION",
                     "retries_exhausted": "FAILED", "refusal": "FAILED"}.get(reason, "UNKNOWN")
            self.value = reply(state, value["text"], reason, stop.get("event_ids", []))
        elif k == "session.error" and ((p.get("error") or {}).get("retry_status") or {}).get("type") != "retrying":
            value["state"] = "FAILED"
        elif k in {"session.status_terminated", "user.interrupt"}:
            value["state"] = "TERMINATED"
            if k == "user.interrupt":
                value["stopReason"] = "interrupted"
        self.finished |= self.value["state"] in {"COMPLETED", "FAILED", "TERMINATED"}
