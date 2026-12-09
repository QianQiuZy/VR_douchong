"""Database and input types shared by room statistics."""

from decimal import ROUND_HALF_UP, Decimal

from sqlalchemy import BigInteger, Numeric
from sqlalchemy.dialects.mysql import BIGINT

ROOM_ID = BigInteger().with_variant(BIGINT(unsigned=True), "mysql")
GIFT_AMOUNT = Numeric(20, 1)
WHOLE_YUAN = Numeric(20, 0)
_MONEY_UNITS = {"gift": Decimal("0.1"), "guard": Decimal(1), "super_chat": Decimal(1)}


def valid_room_id(value: object) -> bool:
    return type(value) is int and 0 < value < 2**64


def money(category: str, value: Decimal | int | float | str) -> Decimal:
    return Decimal(str(value)).quantize(_MONEY_UNITS[category], rounding=ROUND_HALF_UP)
