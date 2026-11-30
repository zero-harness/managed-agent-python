import json
import sys
from managed_agents import connect, ManagedAgentError, SubmissionUnknown

for line in sys.stdin:
    req = json.loads(line)
    try:
        client = connect(req["endpoint"], "fixture", None if req.get("binding") else req["provider"])
        if req.get("reject"):
            raise AssertionError("Unsupported endpoint accepted")
        if req.get("binding"):
            answer = {"provider": client.provider, "lookup": "TURN_LOOKUP" in client.capabilities,
                      "history": "SESSION_EVENTS" in client.capabilities}
        elif req.get("two_turns"):
            session = client.create_session("agent", "env")["id"]
            turns, texts = [], []
            for message in ("hello", "again"):
                turns.append({"sessionId": session, "inputId": client.send(session, message)})
                texts.append(client.await_turn(turns[-1], 3)["text"])
            texts.append(client.await_turn(turns[0], 3)["text"])
            answer = {"texts": texts}
        elif req.get("resources"):
            answer = {"ids": [client.resource(kind, id_)["id"] for kind, id_ in
                              (("agents", "agent"), ("environments", "env"), ("sessions", "s"))]}
        elif req.get("stream"):
            with client.replay_and_stream("s") as frames:
                answer = {"events": [f["event"]["id"] for f in frames if f["event"]]}
        else:
            if req.get("resume"):
                turn = {"sessionId": "s", "inputId": "i"}
            else:
                turn = client.submit(req["agent"], "env", "hello")
            answer = {"reply": client.await_turn(turn, 3)}
    except ValueError:
        if not req.get("reject"):
            raise
        answer = {"rejected": True}
    except ManagedAgentError as exc:
        answer = {"error": "unknown" if isinstance(exc, SubmissionUnknown) else "request", "status": exc.status}
        if isinstance(exc, SubmissionUnknown) and exc.session_id:
            answer["session"] = exc.session_id
    print(json.dumps(answer), flush=True)
