"""meterline: an OpenAI-compatible LLM gateway with a prepaid wallet that never overdraws."""

import os

# LiteLLM otherwise fetches its model cost map from GitHub at import time. meterline prices requests
# from its own pinned table and must start offline.
os.environ.setdefault("LITELLM_LOCAL_MODEL_COST_MAP", "True")

__version__ = "0.1.0"
