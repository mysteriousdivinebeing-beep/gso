"""python-vnet: high-performance packet-processing library.

Public API:
    TXHelper(sock)                       -> non-blocking frame transmitter
    RXHelper(sock, output, framing=True) -> non-blocking frame receiver

Both classes are implemented in the ``vnet._core`` C extension.
"""

from . import _core
from ._core import RXHelper, TXHelper

__all__ = [
    "TXHelper",
    "RXHelper",
]

__version__ = "0.1.0"