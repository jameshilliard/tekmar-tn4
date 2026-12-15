"""Wire observations kept independently of their human-readable projections."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING, NamedTuple, Protocol, assert_never

from .layouts import BLOCK_SELECTORS, block_word_layout
from .line import ClockReport, GroupReport
from .products import corrected_identification, identify_product
from .thermostat import HumidityStatus

if TYPE_CHECKING:
    from collections.abc import Mapping

    from .codec import Fields, Reader
    from .products import NativeProduct

BLOCK_REPORT = 0x2E7
type BlockKey = tuple[int, int | None]


class DecodeQuality(StrEnum):
    COMPLETE = "good"
    PARTIAL = "partial"
    INVALID = "error"


class DecodeAssessment(NamedTuple):
    quality: DecodeQuality
    reason: str
    notice: str | None = None


@dataclass(frozen=True, slots=True)
class BlockReportHeader:
    block_id: int
    support_mask: int
    selector: int | None

    @property
    def key(self) -> BlockKey:
        return self.block_id, self.selector

    @property
    def identifiable(self) -> bool:
        return self.selector is not None or self.block_id not in BLOCK_SELECTORS

    def fields(self) -> Fields:
        return {"block_id": self.block_id, "support_mask": f"0x{self.support_mask:02x}"}


@dataclass(frozen=True, slots=True)
class TruncatedPayload:
    offset: int
    required: int
    available: int
    header: BlockReportHeader | None = None

    @property
    def reason(self) -> str:
        return f"need_{self.required}_bytes_have_{self.available}"


@dataclass(frozen=True, slots=True)
class AmbiguousBlock:
    header: BlockReportHeader
    remainder: bytes


@dataclass(frozen=True, slots=True)
class BlockSlots:
    """Complete packed or positional slot image; padding is not a reported value."""

    header: BlockReportHeader
    positional: bool
    wire: bytes
    extension: bytes

    @property
    def incomplete_word(self) -> bool:
        mask = self.header.support_mask
        for _, width in block_word_layout(self.header.block_id):
            bits = (1 << width) - 1
            if mask & bits not in (0, bits):
                return True
            mask >>= width
        return False

    def value(self, start: int, width: int) -> int | None:
        mask = self.header.support_mask
        selected = (1 << width) - 1
        if ((mask >> start) & selected) != selected:
            return None
        offset = start if self.positional else (mask & ((1 << start) - 1)).bit_count()
        return int.from_bytes(self.wire[offset : offset + width], "little")

    def fields(self) -> Fields:
        fields = self.header.fields()
        if self.positional:
            fields["block_layout"] = "positional"
            for i, byte in enumerate(self.wire):
                if not self.header.support_mask & (1 << i):
                    fields[f"byte{i + 1}_unsupported_raw"] = byte
        if self.extension:
            fields["extension_hex"] = self.extension.hex()
        return fields

    def supported(self) -> dict[int, int]:
        return {
            i: value
            for i in range(self.header.support_mask.bit_length())
            if (value := self.value(i, 1)) is not None
        }


class IdentityField(NamedTuple):
    name: str
    start: int
    width: int


IDENTITY_FIELDS = (
    IdentityField("product_number", 0, 3),
    IdentityField("j_number", 3, 2),
    IdentityField("z_number", 5, 1),
    IdentityField("max_tn4_version", 6, 1),
)


@dataclass(frozen=True, slots=True)
class IdentityBlock:
    """One block-zero observation, not a merged or confirmed device identity."""

    slots: BlockSlots
    product_number: int | None
    j_number: int | None
    z_number: int | None
    max_tn4_version: int | None

    @classmethod
    def read(cls, slots: BlockSlots) -> IdentityBlock:
        return cls(slots, *(slots.value(f.start, f.width) for f in IDENTITY_FIELDS))

    @property
    def product(self) -> NativeProduct | None:
        if self.product_number is None:
            return None
        return identify_product(self.product_number, self.j_number)

    @property
    def quality(self) -> DecodeQuality:
        mask = self.slots.header.support_mask
        if self.slots.extension or mask & 0x80:
            return DecodeQuality.PARTIAL
        for field in IDENTITY_FIELDS:
            bits = ((1 << field.width) - 1) << field.start
            if mask & bits not in (0, bits):
                return DecodeQuality.PARTIAL
        return DecodeQuality.COMPLETE

    def fields(self) -> Fields:
        fields = self.slots.fields()
        fields.update(
            {f"byte{i + 1}_raw": v for i, v in self.slots.supported().items()},
        )
        for field, value in zip(
            IDENTITY_FIELDS,
            (self.product_number, self.j_number, self.z_number, self.max_tn4_version),
            strict=True,
        ):
            if value is not None:
                fields[field.name] = value
        if self.product_number is not None:
            number, part = corrected_identification(self.product_number, self.j_number)
            if number != self.product_number:
                fields["corrected_product_number"] = number
            if part is not None and part != self.j_number:
                fields["corrected_j_number"] = part
            if (product := self.product) is not None:
                fields.update(model=product.model, family=product.family)
        return fields


def read_block(
    r: Reader,
) -> IdentityBlock | BlockSlots | AmbiguousBlock | TruncatedPayload:
    block, mask = r.word(), r.byte()
    data = r.remaining
    spec = BLOCK_SELECTORS.get(block)
    selector = data[0] & spec.mask if spec is not None and mask & 1 and data else None
    header = BlockReportHeader(block, mask, selector)
    count, span = mask.bit_count(), mask.bit_length()
    if count < len(data) < span:
        return AmbiguousBlock(header, data)
    positional = count < span <= len(data)
    if len(data) < count:
        end = len(r.data)
        return TruncatedPayload(end, end + 1, end, header)
    wire = r.take(span if positional else count)
    slots = BlockSlots(header, positional, wire, r.remaining)
    return IdentityBlock.read(slots) if block == 0 else slots


@dataclass(frozen=True, slots=True)
class HumidityObservation:
    status: HumidityStatus
    extension: bytes

    @classmethod
    def read(cls, r: Reader) -> HumidityObservation:
        return cls(HumidityStatus.read(r), r.remaining)

    def fields(self) -> Fields:
        fields = self.status.fields()
        if self.extension:
            fields["extension_hex"] = self.extension.hex()
        return fields


@dataclass(frozen=True, slots=True)
class OpaquePayload:
    wire: bytes
    named: bool


class ReportValue(Protocol):
    def fields(self) -> Fields: ...


@dataclass(frozen=True, slots=True)
class ReportObservation:
    value: ReportValue
    extension: bytes

    def fields(self) -> Fields:
        fields = self.value.fields()
        if self.extension:
            fields["extension_hex"] = self.extension.hex()
        return fields


@dataclass(frozen=True, slots=True)
class FieldPayload:
    """Display projection for message families not yet migrated to typed records."""

    values: Mapping[str, str | int | float]
    extension: bytes


type Tn4Observation = (
    HumidityObservation
    | ReportObservation
    | IdentityBlock
    | BlockSlots
    | AmbiguousBlock
    | TruncatedPayload
    | OpaquePayload
    | FieldPayload
)


def _assess_mapped_report(
    extension: bytes,
    notice: str | None = None,
) -> DecodeAssessment:
    if extension:
        return DecodeAssessment(
            DecodeQuality.PARTIAL,
            "Unmapped report extension",
            notice,
        )
    return DecodeAssessment(
        DecodeQuality.COMPLETE,
        "All reported fields are mapped",
        notice,
    )


def assess_observation(value: Tn4Observation) -> DecodeAssessment | None:
    """Payload coverage, not link integrity or the device's operating condition."""
    match value:
        case TruncatedPayload():
            return DecodeAssessment(
                DecodeQuality.INVALID,
                f"Truncated payload: {value.reason}",
            )
        case AmbiguousBlock():
            return DecodeAssessment(
                DecodeQuality.PARTIAL,
                "Cannot distinguish packed from positional block slots",
            )
        case BlockSlots(incomplete_word=True):
            return DecodeAssessment(
                DecodeQuality.PARTIAL,
                "Only part of a multibyte block field was reported",
            )
        case OpaquePayload():
            reason = (
                "No verified payload layout"
                if value.named
                else "Unrecognized tN4 message ID"
            )
            return DecodeAssessment(DecodeQuality.PARTIAL, reason)
        case HumidityObservation():
            return DecodeAssessment(
                DecodeQuality.PARTIAL,
                "RH flag bits have no verified meanings",
            )
        case ReportObservation(value=GroupReport(), extension=extra):
            return _assess_mapped_report(extra)
        case ReportObservation(value=ClockReport() as clock, extension=extra):
            notice = None
            if clock.reported_time is None:
                notice = "Reported hour or minute is outside the clock range"
            elif clock.date_supported and clock.standard_date is None:
                notice = "Reported calendar date is invalid"
            elif clock.weekday_matches is False:
                notice = "Reported weekday disagrees with the calendar date"
            return _assess_mapped_report(clock.extension or extra, notice)
        case IdentityBlock():
            quality = value.quality
            reason = (
                "All reported identity bytes are mapped"
                if quality is DecodeQuality.COMPLETE
                else "Incomplete identity field, unmapped slot, or trailing bytes"
            )
            return DecodeAssessment(quality, reason)
        case FieldPayload() | BlockSlots() | ReportObservation():
            # These families still use their existing field-by-field coverage.
            return None
    assert_never(value)
