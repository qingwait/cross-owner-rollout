import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from veto_scheduler import select_veto


def item(order, deltas):
    return {
        "action": (order, order), "proposal_order": order,
        "action_id": str(order), "deltas": deltas,
    }


def main():
    global_best, retained, chosen, _ = select_veto([
        item(0, {0: -2, 1: 0}),
        item(1, {0: -1, 1: -1}),
    ])
    assert global_best["action"] == (0, 0)
    assert chosen["action"] == (0, 0)
    assert len(retained) == 2

    global_best, retained, chosen, _ = select_veto([
        item(0, {0: -9, 1: 2}),
        item(1, {0: -3, 1: 0}),
        item(2, {0: 0, 1: 0}),
    ])
    assert global_best["action"] == (0, 0)
    assert [row["action"] for row in retained] == [(1, 1), (2, 2)]
    assert chosen["action"] == (1, 1)

    _, retained, chosen, _ = select_veto([
        item(0, {0: 0, 1: 0}),
        item(1, {0: -2, 1: 3}),
    ])
    assert len(retained) == 1
    assert chosen is None
    print("PASS: zero-change and vetoed-first-choice-with-second-choice")


if __name__ == "__main__":
    main()
