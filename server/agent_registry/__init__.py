"""Agent identity, project authorization, and shadow matching domain."""

from .store import AgentRegistryStore, initialize_schema

__all__ = ["AgentRegistryStore", "initialize_schema"]
