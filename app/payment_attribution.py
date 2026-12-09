"""Short-window joins using upstream payment and award identifiers."""

import datetime
import re
from collections import defaultdict, deque
from dataclasses import dataclass


def upstream_id(value) -> str:
    if type(value) not in (str, int):
        return ""
    value = str(value)
    return value if value not in ("0", "") and re.fullmatch(r"[A-Za-z0-9:._-]{1,160}", value) else ""


@dataclass(frozen=True, slots=True)
class Animation:
    received: datetime.datetime
    order: str
    uid: int
    name: str
    gift_id: int


class Attribution:
    def __init__(self):
        self.animations = defaultdict(lambda: deque(maxlen=128))
        self.pockets = defaultdict(lambda: deque(maxlen=128))
        self.winners = defaultdict(lambda: deque(maxlen=128))

    def notice(self, room, at, order, sender, gift_id):
        window = datetime.timedelta(seconds=3)
        records = self.animations.get(room, ())
        if order:
            matches = {a.uid for a in records if a.order == order and (not gift_id or a.gift_id == gift_id)}
            return (order, matches.pop()) if len(matches) == 1 else (order, 0)
        matches = {(a.order, a.uid) for a in records if a.name == sender and a.gift_id == gift_id
                   and abs(at - a.received) <= window}
        return matches.pop() if len(matches) == 1 else ("", 0)

    def red_guard(self, room, winner, lot, at):
        window = datetime.timedelta(minutes=10)
        lots = {award_lot for when, award_lot, uids in self.winners.get(room, ())
                if winner in uids and abs(at - when) <= window and (not lot or lot == award_lot)}
        if len(lots) != 1:
            return 0, ""
        lot = lots.pop()
        purchasers = {payer for when, payment_lot, payer in self.pockets.get(room, ())
                      if payment_lot == lot and abs(at - when) <= window and payer > 0}
        if len(purchasers) != 1:
            return 0, ""
        return purchasers.pop(), f"guard:award:{lot}:{winner}"


attribution = Attribution()
