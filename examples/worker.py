import os
import sys
from redis import Redis
from managed_agent_relay import RedisRunRelay
from managed_agent_relay.worker import RedisTurnWorker
from endpoint import profile

args = sys.argv[1:]
if not (len(args) == 2 and args[0] == "recover" or len(args) == 3 and args[0] == "start"):
    raise SystemExit("Expected start RUN_ID MESSAGE or recover RUN_ID")
client, agent, environment = profile()
with Redis.from_url(os.environ["REDIS_URL"], decode_responses=True) as redis:
    run = RedisRunRelay(redis, "example", args[1])
    worker = RedisTurnWorker(run, client, os.environ["MA_BINDING"])
    if args[0] == "start":
        worker.start(agent, environment, args[2])
    else:
        worker.recover()
