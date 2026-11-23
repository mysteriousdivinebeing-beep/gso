"""python-vnet: high-performance packet-processing library.

Public API:
    coalesce_tcp(packets) -> bytes
    coalesce_udp(packets) -> bytes
    segment_tcp(buffer)   -> list[bytes]
    segment_udp(buffer)   -> list[bytes]
    FlowManager           -> stateful TCP/UDP flow management
"""

from . import _core
from ._core import (
    FlowManager,
    coalesce_tcp,
    coalesce_udp,
    segment_tcp,
    segment_udp,
)

__all__ = [
    "FlowManager",
    "coalesce_tcp",
    "coalesce_udp",
    "segment_tcp",
    "segment_udp",
]

__version__ = "0.1.0"