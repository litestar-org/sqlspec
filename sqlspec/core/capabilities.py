"""Type coercion and serialization capabilities."""

from typing import Any, Final, Literal, final

from mypy_extensions import mypyc_attr

__all__ = ("TypeCoercionCapabilities",)


_CAPABILITY_SLOTS: Final[tuple[str, ...]] = (
    "datetime_binding",
    "json_columns_decoded",
    "timestamp_precision",
    "uuid_binding",
)


@final
@mypyc_attr(allow_interpreted_subclasses=False, acyclic=True)
class TypeCoercionCapabilities:
    """Type coercion capabilities supported by a database adapter."""

    __slots__ = _CAPABILITY_SLOTS

    def __init__(
        self,
        datetime_binding: Literal["native", "iso_text", "naive_utc"],
        timestamp_precision: Literal["microsecond", "millisecond", "second"],
        json_columns_decoded: bool,
        uuid_binding: Literal["native", "text"],
    ) -> None:
        self.datetime_binding: Final[Literal["native", "iso_text", "naive_utc"]] = datetime_binding
        self.timestamp_precision: Final[Literal["microsecond", "millisecond", "second"]] = timestamp_precision
        self.json_columns_decoded: Final[bool] = json_columns_decoded
        self.uuid_binding: Final[Literal["native", "text"]] = uuid_binding

    def __setattr__(self, name: str, value: Any) -> None:
        if name in _CAPABILITY_SLOTS:
            try:
                super().__getattribute__(name)
            except AttributeError:
                super().__setattr__(name, value)
                return
        msg = f"{type(self).__name__} is immutable"
        raise AttributeError(msg)

    def __delattr__(self, name: str) -> None:
        msg = f"{type(self).__name__} is immutable"
        raise AttributeError(msg)

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, TypeCoercionCapabilities):
            return False
        return (
            self.datetime_binding == other.datetime_binding
            and self.timestamp_precision == other.timestamp_precision
            and self.json_columns_decoded == other.json_columns_decoded
            and self.uuid_binding == other.uuid_binding
        )

    def __hash__(self) -> int:
        return hash((self.datetime_binding, self.timestamp_precision, self.json_columns_decoded, self.uuid_binding))

    def __repr__(self) -> str:
        return (
            f"TypeCoercionCapabilities("
            f"datetime_binding={self.datetime_binding!r}, "
            f"timestamp_precision={self.timestamp_precision!r}, "
            f"json_columns_decoded={self.json_columns_decoded!r}, "
            f"uuid_binding={self.uuid_binding!r})"
        )

    def __reduce__(self) -> tuple[Any, ...]:
        return (
            TypeCoercionCapabilities,
            (self.datetime_binding, self.timestamp_precision, self.json_columns_decoded, self.uuid_binding),
        )
