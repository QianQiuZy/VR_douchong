"""Database and input types shared by room statistics."""

from decimal import Decimal

from sqlalchemy import BigInteger, Numeric
from sqlalchemy.dialects.mysql import BIGINT

ROOM_ID = BigInteger().with_variant(BIGINT(unsigned=True), "mysql")
MONEY = Numeric(20, 3)


def valid_room_id(value: object) -> bool:
    return type(value) is int and 0 < value < 2**64


def money(value: Decimal | int | float | str) -> Decimal:
    return Decimal(str(value)).quantize(Decimal("0.001"))
