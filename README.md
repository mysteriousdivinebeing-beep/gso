# python-vnet

High-performance packet-processing helpers implemented as a CPython C
extension (`vnet._core`).

## Classes

### `TXHelper(sock)`

Queue bytes for transmission on a `SOCK_STREAM` socket and flush them with
`sendmsg(2)`.

* `push(data)` – queue a byte-like object (`bytes`, `bytearray`, `memoryview`).
  Raises `TypeError` if `data` is not byte-like, or `OSError(EAGAIN)` if the
  internal ring buffer is full.
* `flush() -> int` – send queued bytes via `sendmsg` (scatter-gather `iovec`),
  advancing only the bytes the kernel accepted (partial writes supported).
  Returns the number of bytes written. Raises `OSError` on fatal socket errors,
  peer disconnect or EOF.
* `close()` – release the socket reference and ring buffer.

### `RXHelper(sock, output, framing=True)`

Receive frames from a `SOCK_STREAM` socket and write them to a TUN file
descriptor.

* `framing=True` – each frame is prefixed with a 2-byte unsigned big-endian
  length.
* `framing=False` – frame boundaries are derived from the IP header
  (IPv4 `IHL*4` / `total_length`, IPv6 `40 + payload_length`).
* `drain() -> int` – read until `EAGAIN`, emit complete frames to `output`.
  Returns the number of payload bytes written to the TUN fd, `-1` if the TUN fd
  would block, raises `OSError(EAGAIN)` if no complete frame is available, and
  `OSError` on fatal errors, EOF, malformed frames, or a partial TUN write.
* `close()` – release the socket reference and buffers.

## Conventions

* Network byte order (big-endian) for length prefixes and IP header fields.
* Sockets / file descriptors are assumed to be non-blocking; `EAGAIN` /
  `EWOULDBLOCK` is handled cleanly and `EINTR` is retried.
* The GIL is released around `sendmsg`, `recv` and `write`.
* `__init__` may be called more than once; previous state is released first.

## Build

```sh
python3 setup.py build_ext --inplace
```

## Test

```sh
python3 tests/test_helpers.py
```