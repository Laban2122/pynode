"""ForkHandler regression tests: reorg decisions must not be lost when fork
headers arrive out of order (orphan child first, parent later)."""
import sys
sys.dont_write_bytecode = True
import hashlib
import struct

from blockchain.fork_handler import ForkHandler

BITS = 0x207fffff  # regtest-style easy target, valid compact bits


def dsha(b):
    return hashlib.sha256(hashlib.sha256(b).digest()).digest()


def mk(prev, nonce):
    return struct.pack("<i32s32sIII", 1, prev, b"\x00" * 32, 0, BITS, nonce)


def build():
    g = dsha(b"genesis")
    fh = ForkHandler(g, 100, max_depth=100)
    main = []
    prev = g
    for i in range(3):
        hd = mk(prev, i)
        assert fh.on_header(hd) is None
        main.append(hd)
        prev = dsha(hd)
    return g, fh, main


def fork_chain(main, n):
    """n headers branching off main[0] (competing with main[1:])."""
    prev = dsha(main[0])
    out = []
    for i in range(n):
        hd = mk(prev, 1000 + i)
        out.append(hd)
        prev = dsha(hd)
    return out


def test_in_order_reorg():
    g, fh, main = build()
    f = fork_chain(main, 3)  # 3 > 2 blocks on main after main[0]
    decisions = [fh.on_header(h) for h in f]
    d = [x for x in decisions if x]
    assert len(d) == 1
    assert d[0].new_tip_hash == dsha(f[-1])
    assert d[0].new_tail == f


def test_out_of_order_reorg_not_lost():
    g, fh, main = build()
    f = fork_chain(main, 3)
    old_tip = fh.best_tip
    decisions = [fh.on_header(h) for h in (f[2], f[1], f[0])]  # child first
    d = [x for x in decisions if x]
    assert fh.best_tip == dsha(f[2])
    assert len(d) == 1, "reorg decision was dropped"
    assert d[0].old_tip_hash == old_tip
    assert d[0].new_tail == f


def test_reconcile_heals_diverged_tips():
    g, fh, main = build()
    f = fork_chain(main, 3)
    # Simulate the old bug: best_tip moved but caller never saw a decision.
    for h in (f[2], f[1], f[0]):
        fh.on_header(h)
    chain_tip = dsha(main[-1])  # HeaderChain still on stale main chain
    d = fh.reconcile(chain_tip)
    assert d is not None and d.new_tail == f and d.old_tip_hash == chain_tip
    assert fh.reconcile(dsha(f[-1])) is None


def test_plain_extension_no_decision():
    g, fh, main = build()
    nxt = mk(dsha(main[-1]), 77)
    assert fh.on_header(nxt) is None
    assert fh.best_tip == dsha(nxt)


if __name__ == "__main__":
    for n, fn in list(globals().items()):
        if n.startswith("test_"):
            fn()
            print("ok", n)
