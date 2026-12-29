"""问答规划用的常量与封闭词表。"""

from __future__ import annotations

INTENTS = ("knowledge_qa", "out_of_scope")
TASKS = ("lookup", "enumerate", "compare", "summarize", "followup")
EVIDENCE_KINDS = ("passages", "documents", "mixed")
MODES = ("standard", "adaptive", "agentic")
ACTION_TYPES = ("search_passages", "list_documents", "search_in_docs")

TOP_K = 5
RETRY_EXTRA_TOP_K = 3
AUX_MAX_TOKENS = 1024

MAX_ACTIONS = 5
MAX_STANDARD_RETRIES = 1
MAX_ADAPTIVE_RETRIES = 1
MAX_AGENTIC_ITERS = 5
MAX_AGENTIC_TOOLS = 5
AGENTIC_TOOL_FAILURE_LIMIT = 2
AGENTIC_TIMEOUT_S = 12.0
OBSERVATION_CHARS = 1200
CONSECUTIVE_DUP_LIMIT = 2
