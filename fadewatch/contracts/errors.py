class ContractError(Exception):
    """Base class for messages that do not meet their contract."""

    def __init__(self, *, message: str) -> None:
        super().__init__(message)


class InvalidMessageError(ContractError):
    """A record cannot be encoded: a field is missing, extra or of the wrong
    type, or the fields break the rules for its message type."""


class UnknownSchemaError(ContractError):
    """The bytes do not start with this schema's header: they were written with
    another schema, or are not a framed Avro message at all. Decoding them anyway
    could produce plausible but wrong values."""


class CorruptMessageError(ContractError):
    """The header matched, but the rest is not a valid record: it is cut short,
    has bytes left over, or holds impossible values."""
