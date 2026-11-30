import http.client
import json
import re
import time
from contextlib import contextmanager
from urllib.parse import quote, urlencode, urlsplit

from .protocol import SESSION, PREVIEWS, TurnResult, assistant, binding, decode_response, event, reply


class ManagedAgentError(RuntimeError):
    def __init__(self, message, status=0, request_id=None, transport=False):
        super().__init__(message)
        self.status, self.request_id, self.transport = status, request_id, transport


class SubmissionUnknown(ManagedAgentError):
    def __init__(self, session_id, cause=None):
        super().__init__("Submission outcome unknown", getattr(cause, "status", 0), getattr(cause, "request_id", None))
        self.session_id = session_id


def required(value):
    if not isinstance(value, str) or not value.strip():
        raise ValueError("Missing required text or resource ID")
    return value


def segment(value):
    if required(value) in (".", ".."):
        raise ValueError("Invalid resource ID")
    return quote(value, safe="")


class Client:
    def __init__(self, endpoint, api_key=None, provider=None):
        self.provider, self.endpoint = binding(endpoint, provider)
        p = self.provider
        self.capabilities = frozenset(({"TURN_LOOKUP"} if p != "aws" else set()) |
                                      ({"SESSION_EVENTS"} if p in SESSION else set()))
        self.headers = {}
        if p == "aws":
            if api_key:
                raise ValueError("AWS uses IAM credentials")
            return
        required(api_key)
        if p in ("anthropic", "catpaw"):
            self.headers["x-api-key"] = api_key
        elif p == "google":
            self.headers.update({"x-goog-api-key": api_key, "Api-Revision": "2026-05-20"})
        else:
            self.headers["Authorization"] = "Bearer " + api_key
        self.headers.update({
            "anthropic": {"anthropic-beta": "managed-agents-2026-04-01", "anthropic-version": "2023-06-01"},
            "kimi": {"kimi-api-version": "2026-09-01-beta"},
            "zhipu": {"zai-version": "2026-05-26", "zai-beta": "managed-agents-2026-09-22"},
            "openai": {"OpenAI-Beta": "agents=v1"},
        }.get(p, {}))

    @contextmanager
    def _request(self, path, body=None, session=None, stream=False, extra=None):
        u = urlsplit(self.endpoint)
        factory = http.client.HTTPSConnection if u.scheme == "https" else http.client.HTTPConnection
        conn = factory(u.hostname, u.port, timeout=30)
        headers = {**self.headers, "Accept": "text/event-stream" if stream else "application/json", **(extra or {})}
        payload = None
        if body is not None:
            headers["Content-Type"] = "application/json"
            payload = json.dumps(body, ensure_ascii=False).encode()
        try:
            conn.request("POST" if payload is not None else "GET", u.path + path, payload, headers)
            response = conn.getresponse()
            if not 200 <= response.status < 300:
                error = ManagedAgentError("Provider rejected the request", response.status,
                                          response.getheader("x-request-id") or response.getheader("request-id"))
                if body is not None and (response.status == 408 or response.status >= 500):
                    raise SubmissionUnknown(session, error)
                raise error
            yield response
        except (OSError, http.client.HTTPException) as exc:
            if body is not None:
                raise SubmissionUnknown(session) from exc
            raise ManagedAgentError("Upstream read failed", transport=True) from exc
        finally:
            conn.close()

    def _json(self, path, body=None, session=None):
        with self._request(path, body, session) as response:
            data = response.read()
            try:
                value = {} if not data.strip() and body is not None else json.loads(data)
                if not isinstance(value, dict):
                    raise ValueError()
                return value
            except (ValueError, UnicodeError) as exc:
                if body is not None:
                    raise SubmissionUnknown(session) from exc
                raise ManagedAgentError("Invalid provider JSON") from exc

    def _sessions(self):
        if self.provider not in SESSION:
            raise NotImplementedError("Session events unavailable on this adapter")

    def resource(self, kind, id_):
        self._sessions()
        if kind not in {"agents", "environments", "sessions"}:
            raise ValueError("Invalid resource kind")
        return self._json("/" + kind + "/" + segment(id_))

    def create_session(self, agent, environment, title=None):
        self._sessions()
        body = {"environment_id": required(environment)}
        key = "agent_id" if self.provider == "kimi" else "agent"
        body[key] = {"id": required(agent), "type": "agent"} if self.provider == "bailian" else required(agent)
        if title is not None:
            body["title"] = title
        result = self._json("/sessions", body)
        if not result.get("id"):
            raise SubmissionUnknown(None)
        return result

    def send(self, session_id, text):
        self._sessions()
        blocks = [{"type": "text", "text": required(text)}]
        msg = {"type": "user.message", "content": blocks}
        if self.provider == "kimi":
            msg = {"type": "user.message", "data": {"content": blocks}}
        body = {"input": [{"type": "message", "role": "user", "content": blocks}]} if self.provider == "bailian" else {"events": [msg]}
        receipt = self._json("/sessions/" + segment(session_id) + "/events", body, session_id)
        if self.provider == "kimi":
            return receipt.get("event_id") or None
        return (receipt.get("data") or [{}])[0].get("id") or None

    def list_events(self, session_id, token=None):
        self._sessions()
        kimi = self.provider == "kimi"
        query = {"order": "asc", "page_size" if kimi else "limit": 100}
        if token is not None:
            query["page_token" if kimi else "page"] = token
        page = self._json("/sessions/" + segment(session_id) + "/events?" + urlencode(query))
        items = page.get("items" if kimi else "data")
        if not isinstance(items, list):
            raise ManagedAgentError("Missing event array")
        return dict(data=[event(self.provider, raw) for raw in items],
                    next=page.get("next_page_token" if kimi else "next_page"), cursor=page.get("stream_cursor"))

    @contextmanager
    def stream(self, session_id, cursor=None):
        self._sessions()
        path = "/sessions/" + segment(session_id) + "/events/stream"
        headers = {}
        if self.provider == "kimi":
            path += "?" + urlencode({"cursor": cursor or "now"})
        elif cursor is not None:
            if self.provider != "qoder":
                raise ValueError("Use replay_and_stream for this protocol")
            headers["Last-Event-ID"] = cursor
        with self._request(path, stream=True, extra=headers) as response:
            if response.headers.get_content_type() != "text/event-stream":
                raise ManagedAgentError("Expected an SSE response")
            yield self._frames(response)

    def _frames(self, response):
        kind, cursor, data, has_id = "", None, [], False
        for raw in response:
            line = raw.decode("utf-8").rstrip("\r\n")
            if line:
                name, _, value = line.partition(":")
                value = value[1:] if value.startswith(" ") else value
                if name == "data":
                    data.append(value)
                elif name == "event":
                    kind = value
                elif name == "id" and "\x00" not in value:
                    cursor, has_id = value, True
                continue
            if kind == "error":
                raise ManagedAgentError("Provider SSE error")
            if data or has_id:
                try:
                    obj = json.loads("\n".join(data)) if data else {}
                    if not isinstance(obj, dict):
                        raise ValueError()
                except ValueError as exc:
                    raise ManagedAgentError("Invalid provider SSE data") from exc
                if kind == "control" and self.provider == "kimi":
                    cursor = obj.get("cursor", cursor)
                emitted = event(self.provider, obj) if data and kind not in ("control", "heartbeat") else None
                yield {"event": emitted, "cursor": cursor if self.provider in ("kimi", "qoder") else None}
            kind, data, has_id = "", [], False

    @contextmanager
    def replay_and_stream(self, session_id):
        with self.stream(session_id) as live:
            def frames():
                seen = set()
                for page in self._pages(session_id, lambda f: f()):
                    for e in page["data"]:
                        if e["id"] and not e["pending"] and e["type"] not in PREVIEWS:
                            if e["id"] in seen:
                                continue
                            seen.add(e["id"])
                        yield {"event": e, "cursor": None}
                for frame in live:
                    e = frame["event"]
                    if e and e["id"] and not e["pending"] and e["type"] not in PREVIEWS:
                        if e["id"] in seen:
                            continue
                        seen.add(e["id"])
                    yield frame
            yield frames()

    def _pages(self, session_id, read):
        token, seen = None, set()
        while True:
            page = read(lambda: self.list_events(session_id, token))
            yield page
            token = page["next"]
            if not token:
                break
            if token in seen:
                raise ManagedAgentError("Repeated history cursor")
            seen.add(token)

    def submit(self, agent, environment, text):
        required(text)
        p = self.provider
        if p in SESSION:
            session = self.create_session(agent, environment)["id"]
            return dict(sessionId=session, inputId=self.send(session, text))
        if p == "aws":
            from .aws import invoke
            return invoke(self.endpoint, agent, text)
        body = {"input": text}
        if p == "openai":
            body.update(agent_id=required(agent), environment={"type": "openai_hosted"})
            if environment:
                body["environment"]["environment_id"] = environment
            path = "/agents/sessions"
        elif p == "google":
            body.update(agent=required(agent), background=True)
            if environment:
                body["environment"] = environment
            path = "/interactions"
        else:
            body["background"] = True
            path = "/responses?api-version=v1"
        result = self._json(path, body)
        if not result.get("id"):
            raise SubmissionUnknown(None)
        if p == "openai":
            return dict(sessionId=result["id"], inputId=None)
        return dict(sessionId=result["id"], inputId=result["id"], initialReply=decode_response(p, result))

    def await_turn(self, turn, timeout=120):
        if timeout < 0:
            raise ValueError("Negative timeout")
        cached = turn.get("initialReply")
        if cached and cached["state"] != "RUNNING":
            return cached
        if self.provider == "aws":
            raise NotImplementedError("No durable AWS turn lookup")
        session = segment(turn["sessionId"])
        end = time.monotonic() + timeout

        def read(f):
            for attempt in range(1, 4):
                try:
                    return f()
                except ManagedAgentError as exc:
                    delay = 0.1 * attempt
                    transient = exc.transport or exc.status in (408, 500, 502, 503, 504, 529)
                    if not transient or attempt == 3 or time.monotonic() + delay >= end:
                        raise
                    time.sleep(delay)
                    if time.monotonic() >= end:
                        raise

        def get(path):
            return read(lambda: self._json(path))

        reducer = TurnResult(turn.get("inputId"))
        while True:
            if self.provider in SESSION:
                for page in self._pages(turn["sessionId"], read):
                    for e in page["data"]:
                        reducer.accept(e)
                    if timeout and time.monotonic() >= end:
                        break
                result = reducer.value
            elif self.provider == "openai":
                result = self._openai(session, turn.get("inputId"), get, end if timeout else None)
            else:
                path = "/interactions/" + session if self.provider == "google" else "/responses/" + session + "?api-version=v1"
                result = decode_response(self.provider, get(path))
            if result["state"] != "RUNNING" or time.monotonic() >= end:
                return result
            time.sleep(min(0.25, max(0, end - time.monotonic())))
            if time.monotonic() >= end:
                return result

    def _openai(self, session, input_id, get, deadline):
        base = "/agents/sessions/" + session
        if input_id:
            root = get(base + "/turns/" + segment(input_id))
        else:
            rows = get(base + "/turns?order=asc&limit=1").get("data")
            if not isinstance(rows, list):
                raise ManagedAgentError("Missing turns array")
            root = rows[0] if rows else {}
        status = root.get("status", "")
        if not root or status in {"queued", "in_progress", "waiting"}:
            detail = get(base)
            name = detail.get("status")
            if name in ("requires_action", "budget_reached"):
                ids = [a.get("request_id") or a.get("call_id") for a in detail.get("required_actions", [])]
                return reply("NEEDS_ACTION", reason=name, ids=filter(None, ids))
            return reply("FAILED", reason=name) if name == "failed" else reply("RUNNING", reason=status)
        if status != "completed":
            return decode_response("openai", root)
        path = base + "/turns/" + segment(root.get("id")) + "/items?"
        query, seen, text = {"order": "asc", "limit": 100}, set(), ""
        while True:
            page = get(path + urlencode(query))
            if not isinstance(page.get("data"), list):
                raise ManagedAgentError("Missing items array")
            text += assistant(page["data"])
            if not page.get("has_more"):
                return reply("COMPLETED", text, status)
            cursor = page.get("last_id")
            if not cursor or cursor in seen:
                raise ManagedAgentError("Invalid items cursor")
            seen.add(cursor)
            query["after"] = cursor
            if deadline and time.monotonic() >= deadline:
                return reply("RUNNING", text, "reading_items")
