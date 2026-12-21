"""Isolated Strands + Bedrock smoke example; never called automatically.

Run in an isolated Python environment with strands-agents installed and valid
AWS credentials/model access configured. No credentials are read or printed by
this example; AWS SDK credential resolution is left to the environment.
"""

from __future__ import annotations

import os

from strands import Agent
from strands.models import BedrockModel


def main() -> None:
    model_id = os.environ.get("BEDROCK_LLM_MODEL_ID", "nvidia.nemotron-super-3-120b")
    region = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
    model = BedrockModel(
        model_id=model_id,
        region_name=region,
        temperature=0,
        max_tokens=96,
    )
    agent = Agent(model=model, tools=[])
    result = agent("Reply with exactly: strands-bedrock-ready")
    print(str(result))


if __name__ == "__main__":
    main()
