"""Short-window joins using upstream payment and award identifiers."""

import datetime
import re
from collections import defaultdict, deque

GUARD_AWARD_WINDOW = datetime.timedelta(minutes=35)


def upstream_id(value) -> str:
    if type(value) not in (str, int):
        return ""
    value = str(value)
    return value if value not in ("0", "") and re.fullmatch(r"[A-Za-z0-9:._-]{1,160}", value) else ""


class Attribution:
    def __init__(self):
        self.pockets = defaultdict(lambda: deque(maxlen=128))
        self.winners = defaultdict(lambda: deque(maxlen=128))

    def red_guard(self, room, winner, lot, at):
        draws = {}
        for when, award_lot, uids in self.winners.get(room, ()):
            if winner in uids and (not lot or lot == award_lot):
                draws[award_lot] = min(when, draws.get(award_lot, when))
        active = [(award_lot, draw) for award_lot, draw in draws.items()
                  if draw <= at <= draw + GUARD_AWARD_WINDOW]
        if len(active) != 1:
            return 0, ""
        (lot, draw), = active
        purchasers = {payer for when, payment_lot, payer in self.pockets.get(room, ())
                      if payment_lot == lot and when <= draw and payer > 0}
        payer = purchasers.pop() if len(purchasers) == 1 else 0
        return payer, f"guard:award:{lot}:{winner}"


attribution = Attribution()
