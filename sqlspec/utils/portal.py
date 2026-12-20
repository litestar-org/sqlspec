"""Portal provider for calling async functions from synchronous contexts.

Compatibility shim re-exporting :mod:`sqlspec.utils.concurrency._portal`.
"""

from sqlspec.utils.concurrency._portal import Portal, PortalManager, PortalProvider, get_global_portal

__all__ = ("Portal", "PortalManager", "PortalProvider", "get_global_portal")
