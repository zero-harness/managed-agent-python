# Redis Streams 接入示例

从仓库根目录运行 `python -m pip install .`，设置指向同一 Redis 6.2+ 实例的 `REDIS_URL`。以下命令可以在不同机器或进程运行，示例用固定的上游回执和消息演示接管。开始新一轮请更换 run ID。

```sh
python examples/relay.py pause run-demo
python examples/relay.py recover run-demo
python examples/relay.py read run-demo
python examples/relay.py serve run-demo
# 另一终端访问 http://127.0.0.1:8080/events
```

`pause` 模拟受理一轮、保存原生引用和首条消息后交接。接管者复用原引用，同一来源消息在 Redis 中只出现一次。也可以用 `write` 一次完成。SSE 读取端使用 `Last-Event-ID` 续读。仅本地演示使用固定 scope，业务接入请在每次读取前核验租户、成员和会话权限。

把 `produce` 中的样例替换为上游 SDK。在 `new` 分支提交一次并立即保存引用。在 `takeover` 分支仅恢复观察。为慢调用独立续租；续租失败后停止生产，每次追加都有 Redis 端写入校验。缺失回执或无法恢复的上游流应以 UNKNOWN 收尾。在任务执行器中生产，下游断线仅结束该读者。后台调度器应定期接管未完成任务。

<a href="https://github.com/zero-harness/managed-agent-x/blob/main/managed-agent-redis/README.md" target="_blank" rel="noopener noreferrer">三端协议、有效期、重复提交及恢复边界</a>
