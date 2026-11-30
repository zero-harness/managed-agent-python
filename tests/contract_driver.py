import json
import sys
from managed_agents import connect, ManagedAgentError, SubmissionUnknown

for line in sys.stdin:
    req = json.loads(line)
    client = connect(req["endpoint"], None if req["provider"] == "aws" else "fixture", None if req.get("binding") else req["provider"])
    try:
        if req.get("binding"):
            answer = {"provider": client.provider, "lookup": "TURN_LOOKUP" in client.capabilities,
                      "history": "SESSION_EVENTS" in client.capabilities}
        elif req.get("resources"):
            answer = {"ids": [client.resource(kind, id_)["id"] for kind, id_ in
                              (("agents", "agent"), ("environments", "env"), ("sessions", "s"))]}
        elif req.get("stream"):
            with client.replay_and_stream("s") as frames:
                answer = {"events": [f["event"]["id"] for f in frames if f["event"]]}
        else:
            if req.get("resume"):
                turn = {"sessionId": "t" if client.provider in ("google", "microsoft") else "s",
                        "inputId": "i" if "SESSION_EVENTS" in client.capabilities else None}
            else:
                turn = client.submit(req["agent"], "env", "hello")
            answer = {"reply": client.await_turn(turn, 3)}
    except ManagedAgentError as exc:
        answer = {"error": "unknown" if isinstance(exc, SubmissionUnknown) else "request", "status": exc.status}
        if isinstance(exc, SubmissionUnknown) and exc.session_id:
            answer["session"] = exc.session_id
    print(json.dumps(answer), flush=True)
