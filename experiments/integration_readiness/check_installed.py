"""Report package metadata from whichever isolated Python runs this script."""

from __future__ import annotations

import importlib.metadata as metadata
import platform


PACKAGES = (
    "strands-agents",
    "cognee",
    "cognee-community-vector-adapter-qdrant",
    "mem0ai",
    "qdrant-client",
    "neo4j",
    "boto3",
    "fastapi",
    "httpx",
    "pydantic",
    "lancedb",
)


def main() -> None:
    print(f"python={platform.python_version()}")
    for name in PACKAGES:
        try:
            version = metadata.version(name)
        except metadata.PackageNotFoundError:
            version = "NOT INSTALLED"
        print(f"{name}={version}")


if __name__ == "__main__":
    main()
