"""Functional tests for vnet.TXHelper / vnet.RXHelper.

Run with:  python3 tests/test_helpers.py
(plain asserts, no pytest required)
"""
import errno
import os
import socket
import struct
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from vnet import RXHelper, TXHelper  # noqa: E402


def make_pair():
    a, b = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    # The helpers assume non-blocking sockets (per the contract).
    set_nonblock(a.fileno())
    set_nonblock(b.fileno())
    return a, b


def set_nonblock(fd):
    import fcntl
    fl = fcntl.fcntl(fd, fcntl.F_GETFL)
    fcntl.fcntl(fd, fcntl.F_SETFL, fl | os.O_NONBLOCK)


def expect(exc, fn, *a, **k):
    try:
        fn(*a, **k)
    except exc as e:
        return e
    except Exception as e:  # noqa: BLE001
        raise AssertionError(f"expected {exc.__name__}, got {type(e).__name__}: {e}")
    raise AssertionError(f"expected {exc.__name__}, nothing raised")


# ---------------------------------------------------------------- TX
def test_tx_basic():
    a, b = make_pair()
    tx = TXHelper(a)
    tx.push(b"hello")
    assert tx.flush() == 5
    assert b.recv(100) == b"hello"
    tx.close(); a.close(); b.close()
    print("ok tx_basic")


def test_tx_bytearray_and_memoryview():
    a, b = make_pair()
    tx = TXHelper(a)
    tx.push(bytearray(b"abc"))
    tx.push(memoryview(b"def"))
    assert tx.flush() == 6
    assert b.recv(100) == b"abcdef"
    tx.close(); a.close(); b.close()
    print("ok tx_bytearray_and_memoryview")


def test_tx_ring_growth_and_wrap():
    import threading
    import time
    a, b = make_pair()
    tx = TXHelper(a)
    total = 200000
    tx.push(b"x" * total)          # forces growth past initial 4096
    received = bytearray()

    def reader():
        while len(received) < total:
            try:
                chunk = b.recv(65536)
            except BlockingIOError:
                time.sleep(0.001)
                continue
            if not chunk:
                break
            received.extend(chunk)

    t = threading.Thread(target=reader)
    t.start()
    got = 0
    while got < total:
        n = tx.flush()
        if n == 0:
            continue               # would block; reader thread is draining
        got += n
    t.join()
    assert bytes(received) == b"x" * total, (len(received), total)
    tx.close(); a.close(); b.close()
    print("ok tx_ring_growth_and_wrap")


def test_tx_push_type_errors():
    a, b = make_pair()
    tx = TXHelper(a)
    expect(TypeError, tx.push, 123)
    expect(TypeError, tx.push, "string")
    expect(TypeError, tx.push, [1, 2, 3])
    tx.close(); a.close(); b.close()
    print("ok tx_push_type_errors")


def test_tx_invalid_sock():
    r, w = os.pipe()
    expect(TypeError, TXHelper, 12345)          # not a socket
    f = os.fdopen(r)                            # regular file -> not SOCK_STREAM
    try:
        expect(TypeError, TXHelper, f)
    finally:
        f.close()
    os.close(w)
    print("ok tx_invalid_sock")


def test_tx_reinit_and_close():
    a, b = make_pair()
    tx = TXHelper(a)
    tx.push(b"one")
    tx.__init__(a)                               # re-init must not leak/corrupt
    tx.push(b"two")
    assert tx.flush() == 3
    assert b.recv(100) == b"two"
    tx.close()
    expect(OSError, tx.push, b"x")
    expect(OSError, tx.flush)
    tx.close()                                   # idempotent
    a.close(); b.close()
    print("ok tx_reinit_and_close")


# ---------------------------------------------------------------- RX
def build_frame(payload):
    return struct.pack(">H", len(payload)) + payload


def test_rx_framing_basic():
    a, b = make_pair()
    r, w = os.pipe()
    rx = RXHelper(a, w, framing=True)
    b.sendall(build_frame(b"hello world"))
    n = rx.drain()
    assert n == 11, n
    assert os.read(r, 100) == b"hello world"
    rx.close(); a.close(); b.close(); os.close(r); os.close(w)
    print("ok rx_framing_basic")


def test_rx_framing_partial_then_complete():
    a, b = make_pair()
    r, w = os.pipe()
    rx = RXHelper(a, w, framing=True)
    frame = build_frame(b"payload123")
    b.sendall(frame[:4])                          # prefix + partial payload
    e = expect(OSError, rx.drain)
    assert e.errno == errno.EAGAIN, e.errno
    b.sendall(frame[4:])
    assert rx.drain() == 10
    assert os.read(r, 100) == b"payload123"
    rx.close(); a.close(); b.close(); os.close(r); os.close(w)
    print("ok rx_framing_partial_then_complete")


def test_rx_ipv4():
    a, b = make_pair()
    r, w = os.pipe()
    rx = RXHelper(a, w, framing=False)
    # 20-byte IPv4 header, total length 20 (no payload), proto TCP
    pkt = struct.pack(">BBHHHBBH4s4s",
                      0x45, 0, 20, 0, 0, 64, 6, 0,
                      bytes([1, 2, 3, 4]), bytes([5, 6, 7, 8]))
    b.sendall(pkt)
    n = rx.drain()
    assert n == 20, n
    assert os.read(r, 100) == pkt
    rx.close(); a.close(); b.close(); os.close(r); os.close(w)
    print("ok rx_ipv4")


def test_rx_ipv6():
    a, b = make_pair()
    r, w = os.pipe()
    rx = RXHelper(a, w, framing=False)
    payload = b"abc"
    # IPv6 fixed header: version/traffic/flow, payload len, next hdr, hop, src, dst
    hdr = struct.pack(">IHBB", 0x60000000, len(payload), 6, 64) + b"\x00" * 32
    pkt = hdr + payload
    b.sendall(pkt)
    n = rx.drain()
    assert n == 40 + len(payload), n
    assert os.read(r, 100) == pkt
    rx.close(); a.close(); b.close(); os.close(r); os.close(w)
    print("ok rx_ipv6")


def test_rx_malformed():
    # bad version
    a, b = make_pair(); r, w = os.pipe()
    rx = RXHelper(a, w, framing=False)
    b.sendall(b"\x99" + b"\x00" * 30)
    expect(OSError, rx.drain)
    rx.close(); a.close(); b.close(); os.close(r); os.close(w)

    # IPv4 IHL < 5
    a, b = make_pair(); r, w = os.pipe()
    rx = RXHelper(a, w, framing=False)
    b.sendall(b"\x44" + b"\x00" * 30)            # version 4, ihl 4
    expect(OSError, rx.drain)
    rx.close(); a.close(); b.close(); os.close(r); os.close(w)

    # IPv4 total length < header length
    a, b = make_pair(); r, w = os.pipe()
    rx = RXHelper(a, w, framing=False)
    b.sendall(struct.pack(">BBH", 0x45, 0, 10) + b"\x00" * 30)
    expect(OSError, rx.drain)
    rx.close(); a.close(); b.close(); os.close(r); os.close(w)
    print("ok rx_malformed")


def test_rx_eof():
    a, b = make_pair(); r, w = os.pipe()
    rx = RXHelper(a, w, framing=True)
    b.close()
    expect(OSError, rx.drain)
    rx.close(); a.close(); os.close(r); os.close(w)
    print("ok rx_eof")


def test_rx_tun_eagain():
    a, b = make_pair()
    r, w = os.pipe()
    set_nonblock(w)
    # Fill the pipe so the next write would block.
    filler = b"F" * 4096
    while True:
        try:
            os.write(w, filler)
        except BlockingIOError:
            break
    rx = RXHelper(a, w, framing=True)
    b.sendall(build_frame(b"Z" * 1000))
    n = rx.drain()
    assert n == -1, n
    rx.close(); a.close(); b.close(); os.close(r); os.close(w)
    print("ok rx_tun_eagain")


def test_rx_validation():
    a, b = make_pair(); r, w = os.pipe()
    expect(TypeError, RXHelper, 999, w)                 # bad socket
    f = os.fdopen(r)                                    # not a stream socket
    try:
        expect(TypeError, RXHelper, f, w)
    finally:
        f.close()
    expect(ValueError, RXHelper, a, -1)                 # negative output
    expect(TypeError, RXHelper, a, "notint")            # non-int output
    a.close(); b.close(); os.close(w)
    print("ok rx_validation")


def test_roundtrip():
    """TX on one end -> RX on the other, framed."""
    a, b = make_pair()
    r, w = os.pipe()
    tx = TXHelper(a)
    rx = RXHelper(b, w, framing=True)
    for i in range(50):
        payload = f"frame-{i}".encode() * (i + 1)
        tx.push(build_frame(payload))
        assert tx.flush() == len(payload) + 2
        assert rx.drain() == len(payload)
    out = os.read(r, 10_000_000)
    # verify concatenation
    expect_out = b"".join(f"frame-{i}".encode() * (i + 1) for i in range(50))
    assert out == expect_out
    tx.close(); rx.close(); a.close(); b.close(); os.close(r); os.close(w)
    print("ok roundtrip")


if __name__ == "__main__":
    test_tx_basic()
    test_tx_bytearray_and_memoryview()
    test_tx_ring_growth_and_wrap()
    test_tx_push_type_errors()
    test_tx_invalid_sock()
    test_tx_reinit_and_close()
    test_rx_framing_basic()
    test_rx_framing_partial_then_complete()
    test_rx_ipv4()
    test_rx_ipv6()
    test_rx_malformed()
    test_rx_eof()
    test_rx_tun_eagain()
    test_rx_validation()
    test_roundtrip()
    print("\nALL TESTS PASSED")