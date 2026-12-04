#!/usr/bin/env python3
"""Linux loopback reference measurements for SO_RCVBUF on IPv4 UDP sockets.

Run inside a Linux host (loopback interface):

    python3 linux_udp_rcvbuf.py

The script measures:
  1. the requests-to-readback mapping of SO_RCVBUF (Linux doubles the
     request and clamps it against net.core.rmem_max);
  2. per-socket independence of two sockets with different requests;
  3. how many sequenced datagrams a socket keeps queued when the whole
     batch is sent before the receiver starts reading;
  4. shrinking SO_RCVBUF after a batch is already queued.
"""

import socket
import struct
import sys

SOL_SOCKET = socket.SOL_SOCKET
SO_RCVBUF = socket.SO_RCVBUF
SO_SNDBUF = socket.SO_SNDBUF

PAYLOAD_LEN = 500
BATCH = 600
SMALL_REQ = 8 * 1024
BIG_REQ = 128 * 1024


def make_socket(req=None):
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    if req is not None:
        sock.setsockopt(SOL_SOCKET, SO_RCVBUF, req)
    return sock


def readback(req):
    sock = make_socket(req)
    try:
        return sock.getsockopt(SOL_SOCKET, SO_RCVBUF)
    finally:
        sock.close()


def read_all(sock):
    """Drain every queued datagram without blocking and return the payloads."""
    sock.setblocking(False)
    payloads = []
    while True:
        try:
            payloads.append(sock.recv(65535))
        except BlockingIOError:
            return payloads


def make_payload(seq):
    head = struct.pack(">I", seq)
    return head + b"x" * (PAYLOAD_LEN - len(head))


def send_batch(peer_port, count):
    tx = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    # Keep the sender from blocking while the receiver queue fills.
    tx.setsockopt(SOL_SOCKET, SO_SNDBUF, 8 * 1024 * 1024)
    tx.settimeout(0.5)
    sent = 0
    for seq in range(count):
        tx.sendto(make_payload(seq), ("127.0.0.1", peer_port))
        sent += 1
    tx.close()
    return sent


def queued_batch(req):
    """Send a full batch first, then count/report what the receiver kept."""
    rx = make_socket(req)
    rx.bind(("127.0.0.1", 0))
    port = rx.getsockname()[1]
    sent = send_batch(port, BATCH)
    payloads = read_all(rx)
    rx.close()
    seqs = [struct.unpack(">I", p[:4])[0] for p in payloads]
    total = sum(len(p) for p in payloads)
    ordered = seqs == list(range(len(seqs)))
    return sent, len(payloads), total, ordered, seqs


def shrink_test(big_req, small_req):
    rx = make_socket(big_req)
    big_readback = rx.getsockopt(SOL_SOCKET, SO_RCVBUF)
    rx.bind(("127.0.0.1", 0))
    port = rx.getsockname()[1]
    sent = send_batch(port, BATCH)
    # Shrink only after the batch has been queued, then keep reading.
    rx.setsockopt(SOL_SOCKET, SO_RCVBUF, small_req)
    small_readback = rx.getsockopt(SOL_SOCKET, SO_RCVBUF)
    queued = read_all(rx)
    queued_seqs = [struct.unpack(">I", p[:4])[0] for p in queued]
    # After draining, the same batch must fit only the shrunken capacity.
    sent2 = send_batch(port, BATCH)
    refilled = read_all(rx)
    refilled_seqs = [struct.unpack(">I", p[:4])[0] for p in refilled]
    rx.close()
    return {
        "sent": sent,
        "big_readback": big_readback,
        "small_readback": small_readback,
        "queued_count": len(queued),
        "queued_bytes": sum(len(p) for p in queued),
        "queued_ordered": queued_seqs == list(range(len(queued_seqs))),
        "queued_exceeds_small": sum(len(p) for p in queued) > small_readback,
        "sent_after_drain": sent2,
        "refilled_count": len(refilled),
        "refilled_bytes": sum(len(p) for p in refilled),
        "refilled_ordered": refilled_seqs == list(range(len(refilled_seqs))),
        "refilled_exceeds_small": sum(len(p) for p in refilled) > small_readback,
    }


def main():
    print("kernel:", " ".join(sys.platform.split()) or sys.platform)
    import platform

    print("release:", platform.release())
    print("rmem_default:", readback(None))
    print()
    print("== request -> readback ==")
    for req in (0, 1, 1024, 2048, 4096, 8192, 65536, 131072, 262144,
                1048576, 3145728, 8388608):
        print(f"request={req:>9} readback={readback(req):>9}")
    print()

    print("== two independent sockets ==")
    a = make_socket(SMALL_REQ)
    b = make_socket(BIG_REQ)
    a_readback, b_readback = a.getsockopt(SOL_SOCKET, SO_RCVBUF), b.getsockopt(
        SOL_SOCKET, SO_RCVBUF
    )
    print(f"small request={SMALL_REQ} readback={a_readback}")
    print(f"big   request={BIG_REQ} readback={b_readback}")
    b.setsockopt(SOL_SOCKET, SO_RCVBUF, SMALL_REQ)
    a2, b2 = a.getsockopt(SOL_SOCKET, SO_RCVBUF), b.getsockopt(SOL_SOCKET, SO_RCVBUF)
    print(f"after shrinking big socket: small={a2} big={b2}")
    a.close()
    b.close()
    print()

    print("== queued batch before reading ==")
    for req in (SMALL_REQ, BIG_REQ):
        sent, got, total, ordered, _ = queued_batch(req)
        readback_val = readback(req)
        print(
            f"request={req} readback={readback_val} sent={sent} "
            f"received={got} bytes={total} ordered={ordered}"
        )
    print()

    print("== shrink from big to small after queueing ==")
    result = shrink_test(BIG_REQ, SMALL_REQ)
    for key, value in result.items():
        if key.startswith("queued") or key.startswith("refilled"):
            print(f"{key}: {value}")
    print(
        f"sent={result['sent']} big_readback={result['big_readback']} "
        f"small_readback={result['small_readback']}"
    )


if __name__ == "__main__":
    main()
