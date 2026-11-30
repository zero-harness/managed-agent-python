from contextlib import closing
import re
from urllib.parse import urlsplit
from uuid import uuid4
from .client import ManagedAgentError, SubmissionUnknown
from .protocol import reply


def invoke(endpoint, arn, text):
    import boto3
    from botocore.config import Config
    from botocore.exceptions import BotoCoreError, ClientError

    match = re.fullmatch(r"arn:(aws|aws-cn|aws-us-gov):bedrock-agentcore:([a-z0-9-]+):[0-9]{12}:harness/[A-Za-z0-9_-]+", arn or "")
    if not match:
        raise ValueError("Expected an AgentCore harness ARN")
    region = match.group(2)
    host = urlsplit(endpoint).hostname
    if host.startswith("bedrock-agentcore.") and not host.startswith("bedrock-agentcore." + region + "."):
        raise ValueError("Harness and endpoint regions differ")
    session = str(uuid4())
    config = Config(retries={"total_max_attempts": 1}, read_timeout=120)
    with closing(boto3.client("bedrock-agentcore", region_name=region, endpoint_url=endpoint, config=config)) as client:
        assistant, output, stop, calls = False, [], None, []
        try:
            response = client.invoke_harness(harnessArn=arn, runtimeSessionId=session,
                                             messages=[{"role": "user", "content": [{"text": text}]}])
            stream = response["stream"]
            try:
                for frame in stream:
                    if "messageStart" in frame:
                        assistant = frame["messageStart"].get("role") == "assistant"
                        output, stop, calls = [], None, []
                    if assistant and "toolUse" in frame.get("contentBlockStart", {}).get("start", {}):
                        calls.append(frame["contentBlockStart"]["start"]["toolUse"].get("toolUseId"))
                    if assistant and "contentBlockDelta" in frame:
                        output.append(frame["contentBlockDelta"].get("delta", {}).get("text", ""))
                    if "messageStop" in frame:
                        stop = frame["messageStop"].get("stopReason")
            finally:
                stream.close()
        except ClientError as error:
            meta = error.response.get("ResponseMetadata", {})
            status = meta.get("HTTPStatusCode", 0)
            failure = ManagedAgentError("AgentCore invocation failed", status, meta.get("RequestId"))
            if 400 <= status < 500 and status != 408:
                raise failure from error
            raise SubmissionUnknown(session, failure) from error
        except (BotoCoreError, OSError) as error:
            raise SubmissionUnknown(session) from error
    if not assistant or not stop:
        raise SubmissionUnknown(session)
    state = {"end_turn": "COMPLETED", "stop_sequence": "COMPLETED", "tool_use": "NEEDS_ACTION",
             "interrupted": "TERMINATED"}.get(stop, "UNKNOWN")
    if stop in {"max_tokens", "max_iterations_exceeded", "max_output_tokens_exceeded", "malformed_tool_use",
                "content_filtered", "malformed_model_output", "model_context_window_exceeded", "timeout_exceeded", "hook_stopped"}:
        state = "FAILED"
    ids = calls if state == "NEEDS_ACTION" and len(calls) == 1 and calls[0] else []
    return dict(sessionId=session, inputId=None, initialReply=reply(state, "".join(output), stop, ids))
