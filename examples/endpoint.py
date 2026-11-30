"""Use the same provider profile names as the Java example."""
import json
import os
import sys
from managed_agents import connect


def profile():
    name = os.getenv("MA_PROVIDER")
    prefix = "MA_" + name.upper() + "_" if name else "MA_"
    get = lambda key: os.getenv(prefix + key)
    client = connect(os.getenv("MA_ENDPOINT") or get("ENDPOINT"), get("API_KEY"), name)
    return client, get("AGENT_ID"), get("ENVIRONMENT_ID")


if __name__ == "__main__":
    client, agent, environment = profile()
    args = sys.argv[1:]
    if len(args) in (2, 3) and args[0] == "resume":
        turn = {"sessionId": args[1], "inputId": args[2] if len(args) == 3 else None}
    elif len(args) == 1:
        turn = client.submit(agent, environment, args[0])
        print(json.dumps({k: turn.get(k) for k in ("sessionId", "inputId")}))
    else:
        raise SystemExit("Pass a quoted message or resume SESSION_ID [INPUT_ID]")
    print(json.dumps(client.await_turn(turn), ensure_ascii=False))
