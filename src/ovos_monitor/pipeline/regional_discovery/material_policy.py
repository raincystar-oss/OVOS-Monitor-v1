from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class MaterialsSelectionPolicy:
    save_all_project_materials: bool = True
    target_material_types: set[str] = field(
        default_factory=lambda: {"ovos", "vbr", "tx", "pzu2", "pz", "plrn", "oos", "ohd", "eohd", "other_material"}
    )
    allowed_delivery_without_type: bool = True
    min_material_priority: float = 0.65


DEFAULT_MATERIALS_POLICY = MaterialsSelectionPolicy()


def is_target_material_type(material_type: str | None, policy: MaterialsSelectionPolicy = DEFAULT_MATERIALS_POLICY) -> bool:
    return material_type in policy.target_material_types


def is_allowed_material_asset(material_type: str | None, policy: MaterialsSelectionPolicy = DEFAULT_MATERIALS_POLICY) -> bool:
    if policy.save_all_project_materials:
        return True
    if is_target_material_type(material_type, policy):
        return True
    if policy.allowed_delivery_without_type and material_type is None:
        return True
    return False
