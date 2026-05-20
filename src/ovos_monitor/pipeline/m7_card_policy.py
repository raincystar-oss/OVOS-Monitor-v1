from __future__ import annotations

CARD_CARGO_CAPACITY_FIELDS = ("cargo_type", "total_capacity", "cargo_capacities")

APPLICABILITY_CORE = "core"
APPLICABILITY_OPTIONAL = "optional"
APPLICABILITY_NOT_APPLICABLE = "not_applicable"

CARD_FIELD_APPLICABILITY_BY_OBJECT_TYPE: dict[str, dict[str, str]] = {
    "terminal_complex": {
        "cargo_type": APPLICABILITY_CORE,
        "total_capacity": APPLICABILITY_CORE,
        "cargo_capacities": APPLICABILITY_OPTIONAL,
    },
    "berth": {
        "cargo_type": APPLICABILITY_OPTIONAL,
        "total_capacity": APPLICABILITY_OPTIONAL,
        "cargo_capacities": APPLICABILITY_OPTIONAL,
    },
    "cargo_front": {
        "cargo_type": APPLICABILITY_CORE,
        "total_capacity": APPLICABILITY_CORE,
        "cargo_capacities": APPLICABILITY_OPTIONAL,
    },
    "warehouse_or_storage": {
        "cargo_type": APPLICABILITY_OPTIONAL,
        "total_capacity": APPLICABILITY_OPTIONAL,
        "cargo_capacities": APPLICABILITY_OPTIONAL,
    },
    "rail_infrastructure": {
        "cargo_type": APPLICABILITY_OPTIONAL,
        "total_capacity": APPLICABILITY_OPTIONAL,
        "cargo_capacities": APPLICABILITY_OPTIONAL,
    },
    "conveyor_infrastructure": {
        "cargo_type": APPLICABILITY_OPTIONAL,
        "total_capacity": APPLICABILITY_OPTIONAL,
        "cargo_capacities": APPLICABILITY_OPTIONAL,
    },
    "bunkering_or_ship_supply": {
        "cargo_type": APPLICABILITY_OPTIONAL,
        "total_capacity": APPLICABILITY_OPTIONAL,
        "cargo_capacities": APPLICABILITY_OPTIONAL,
    },
    "port_service_activity": {
        "cargo_type": APPLICABILITY_OPTIONAL,
        "total_capacity": APPLICABILITY_OPTIONAL,
        "cargo_capacities": APPLICABILITY_OPTIONAL,
    },
    "hydrotechnical_structure": {
        "cargo_type": APPLICABILITY_OPTIONAL,
        "total_capacity": APPLICABILITY_OPTIONAL,
        "cargo_capacities": APPLICABILITY_OPTIONAL,
    },
    "non_typical": {
        "cargo_type": APPLICABILITY_OPTIONAL,
        "total_capacity": APPLICABILITY_OPTIONAL,
        "cargo_capacities": APPLICABILITY_OPTIONAL,
    },
    "unknown": {
        "cargo_type": APPLICABILITY_OPTIONAL,
        "total_capacity": APPLICABILITY_OPTIONAL,
        "cargo_capacities": APPLICABILITY_OPTIONAL,
    },
    "dredging_area": {
        "cargo_type": APPLICABILITY_NOT_APPLICABLE,
        "total_capacity": APPLICABILITY_NOT_APPLICABLE,
        "cargo_capacities": APPLICABILITY_NOT_APPLICABLE,
    },
    "port_wide_infrastructure": {
        "cargo_type": APPLICABILITY_NOT_APPLICABLE,
        "total_capacity": APPLICABILITY_NOT_APPLICABLE,
        "cargo_capacities": APPLICABILITY_NOT_APPLICABLE,
    },
    "shore_protection": {
        "cargo_type": APPLICABILITY_NOT_APPLICABLE,
        "total_capacity": APPLICABILITY_NOT_APPLICABLE,
        "cargo_capacities": APPLICABILITY_NOT_APPLICABLE,
    },
}


def card_field_applicability(object_type: str | None, field: str) -> str:
    if field not in CARD_CARGO_CAPACITY_FIELDS:
        return APPLICABILITY_CORE
    object_key = str(object_type or "unknown")
    return CARD_FIELD_APPLICABILITY_BY_OBJECT_TYPE.get(
        object_key,
        CARD_FIELD_APPLICABILITY_BY_OBJECT_TYPE["unknown"],
    ).get(field, APPLICABILITY_OPTIONAL)


def not_applicable_card_fields(object_type: str | None) -> set[str]:
    return {
        field
        for field in CARD_CARGO_CAPACITY_FIELDS
        if card_field_applicability(object_type, field) == APPLICABILITY_NOT_APPLICABLE
    }
