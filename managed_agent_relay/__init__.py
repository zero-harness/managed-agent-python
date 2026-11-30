"""A shared Redis Streams journal. Pass a redis-py client with decode_responses=True."""
from base64 import urlsafe_b64encode
from dataclasses import dataclass
from importlib.resources import files
from typing import Optional
from uuid import uuid4

_SCRIPT = files(__package__).joinpath("relay.lua").read_text(encoding="utf-8")


def _part(value):
    if not isinstance(value, str) or not value:
        raise ValueError("Missing scope or run ID")
    return urlsafe_b64encode(value.encode()).rstrip(b"=").decode()


@dataclass(frozen=True)
class Entry:
    id: str
    type: str
    data: str
    terminal: bool


@dataclass(frozen=True)
class Page:
    closed: bool
    entries: list


@dataclass(frozen=True)
class Claim:
    status: str
    reference: Optional[str]
    writer: Optional["Writer"]


class Writer:
    def __init__(self, relay, token):
        self._relay = relay
        self._token = token

    def bind(self, reference):
        self._relay._call("bind", self._token, reference)

    def renew(self):
        self._relay._call("renew", self._token, self._relay.lease_ms)

    def release(self):
        self._relay._call("release", self._token)

    def publish(self, source_id, kind, data, terminal=False):
        return self._relay._call("publish", self._token, source_id, kind, data, "1" if terminal else "0")


class RedisRunRelay:
    def __init__(self, redis, scope, run_id, lease_ms=15000):
        if not 100 <= lease_ms <= 3600000:
            raise ValueError("Invalid lease duration")
        self.lease_ms = lease_ms
        self._redis = redis
        prefix = "max:relay:v1:{" + _part(scope) + "." + _part(run_id) + "}"
        self._keys = [prefix + suffix for suffix in (":state", ":events", ":lease")]

    def _call(self, *args):
        return self._redis.eval(_SCRIPT, 3, *self._keys, *args)

    def claim(self, binding, fingerprint=None):
        if not binding or fingerprint == "":
            raise ValueError("Empty binding or fingerprint")
        token = str(uuid4())
        result = self._call("claim", token, binding, fingerprint or "", self.lease_ms)
        if len(result) == 1:
            return Claim(result[0], None, None)
        return Claim(result[0], result[1], Writer(self, token))

    def read(self, after="0-0"):
        state, records = self._call("read", "", after)
        entries = [Entry(id_, fields[1], fields[3], fields[5] == "1") for id_, fields in records]
        return Page(state == "closed", entries)
