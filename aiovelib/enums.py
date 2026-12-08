from enum import Enum, IntEnum, IntFlag


class SafeStrEnum(str, Enum):
    def __str__(self) -> str:
        return self.value


class SafeIntEnum(IntEnum):
    @classmethod
    def _missing_(cls, value):
        obj = int.__new__(cls, value)
        obj._name_ = f"UNKNOWN_{value}"
        obj._value_ = value
        return obj


class SafeIntFlag(IntFlag):
    """An integer bitmask that preserves unknown bits and supports combinations."""
