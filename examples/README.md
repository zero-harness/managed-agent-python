# 厂商接入与跨实例续读

在仓库根目录执行 `python -m pip install '.[redis]'`。仅使用 HTTP 厂商时可执行 `python -m pip install .`。Redis 接力使用 `redis` extra。将凭据和已开通的托管资源 ID 注入进程环境。

```sh
export MA_CATPAW_ENDPOINT=https://api.catpaw.meituan.com/v1
# 注入 MA_CATPAW_API_KEY、MA_CATPAW_AGENT_ID、MA_CATPAW_ENVIRONMENT_ID
export MA_PROVIDER=CATPAW
python examples/endpoint.py "用一句话介绍你的能力"
python examples/endpoint.py resume SESSION_ID INPUT_EVENT_ID
```

切换预设只需修改 `MA_PROVIDER`。例如 百炼 Managed Agents 使用 `MA_BAILIAN_ENDPOINT`、`MA_BAILIAN_API_KEY`、`MA_BAILIAN_AGENT_ID` 和 `MA_BAILIAN_ENVIRONMENT_ID`。临时覆盖地址用 `MA_ENDPOINT`。省略厂商名时从官方地址识别协议，读取 `MA_API_KEY`、`MA_AGENT_ID`、`MA_ENVIRONMENT_ID`。私有网关须指定厂商名。<a href="https://github.com/zero-harness/managed-agent-x/blob/main/examples/README.md" target="_blank" rel="noopener noreferrer">七个托管产品的 endpoint、认证与资源要求</a>

## 在同一会话连续提问

七个声明 `SESSION_EVENTS` 的适配器支持复用会话。在 `examples/` 目录中可以使用以下代码。完整处理上一轮后再发下一轮，并保存每次的输入回执。

```python
from endpoint import profile

client, agent, environment = profile()
session = client.create_session(agent, environment)["id"]
for text in ("介绍产品", "把上一个回答压缩成一句话"):
    input_id = client.send(session, text)
    if not input_id:
        raise RuntimeError("输入已提交，请核对会话历史")
    result = client.await_turn({"sessionId": session, "inputId": input_id})
    print(result["text"])
    if result["state"] != "COMPLETED":
        break
```

## 在不同机器上提交和续读

让 worker 和读取端连接同一个 Redis 6.2+。为 worker 设置 `MA_BINDING`，标识固定的厂商账号、部署和配置版本。同一次任务重用同一个 run ID。

```sh
export REDIS_URL=redis://127.0.0.1:6379
export MA_BINDING=catpaw-demo-v1
python examples/worker.py start run-demo "介绍一下你的能力"
# 另一个进程，或使用相同绑定的恢复任务
python examples/worker.py recover run-demo
# HTTP 读者只需 REDIS_URL
python examples/relay.py serve run-demo
curl -N http://127.0.0.1:8080/events
```

重连时发送 `Last-Event-ID`，值取上次成功处理的 Redis 事件 ID。示例只监听回环地址，使用固定 scope。业务服务应在读写前鉴权，并让后台任务调度器对未完成 run 调用 `recover`。七个适配器都能从会话历史补回完整消息。缺失可恢复回执时，终态为 `UNKNOWN`。

只试 Redis 接力可依次运行 `python examples/relay.py pause run-local`、`python examples/relay.py recover run-local`、`python examples/relay.py read run-local`。这些命令使用本地样例数据。<a href="https://github.com/zero-harness/managed-agent-x/blob/main/managed-agent-redis/README.md" target="_blank" rel="noopener noreferrer">租约、有效期与恢复边界</a> · <a href="https://github.com/zero-harness/managed-agent-x/blob/main/contracts/runtime" target="_blank" rel="noopener noreferrer">三端共享契约测试</a>
