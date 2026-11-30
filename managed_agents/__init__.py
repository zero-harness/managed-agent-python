"""Native Managed Agent X client. Timeouts on await_turn are expressed in seconds."""
from .client import Client, ManagedAgentError, SubmissionUnknown

connect = Client
__all__ = ["Client", "connect", "ManagedAgentError", "SubmissionUnknown"]
