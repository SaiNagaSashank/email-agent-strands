"""Native Windows integrations for Strands, Cognee, Mem0 and SeaweedFS.

Optional provider SDKs are imported lazily. Install the ``native-live`` extra
before constructing these integrations.
"""

from app.integrations.live.providers import CogneeMemoryProvider, Mem0MemoryProvider
from app.integrations.live.storage import SeaweedFSObjectStorage
from app.integrations.live.ingestion import EmailMemoryIngestor
from app.integrations.live.workspace import WorkspaceCoordinator
from app.integrations.live.agent import StrandsAgentService

__all__ = [
    "CogneeMemoryProvider", "Mem0MemoryProvider", "SeaweedFSObjectStorage",
    "EmailMemoryIngestor", "WorkspaceCoordinator", "StrandsAgentService",
]
