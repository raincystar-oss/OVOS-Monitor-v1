import unittest

from ovos_monitor.pipeline.fragment_classifier import classify_project_fragment


class FragmentClassifierNoiseTests(unittest.TestCase):
    def assert_noise(self, fragment_text: str, section_heading: str, section_type: str) -> None:
        result = classify_project_fragment(
            fragment_text=fragment_text,
            selection_reason="section_block",
            parse_quality="text",
            section_heading=section_heading,
            section_type=section_type,
            document_role_rank="primary",
        )

        self.assertIn(result.topic_primary, {"auxiliary_equipment_noise", "environmental_noise", "general_port_context_noise"})
        self.assertEqual(result.fragment_role, "noise")
        self.assertEqual(result.evidence_priority, "exclude")

    def test_workplace_organization_is_low_value_noise(self) -> None:
        self.assert_noise(
            "Организация труда на рабочих местах принята в соответствии с типовым проектом организации труда "
            "и включает планирование и организацию рабочего места.",
            "Организация труда",
            "equipment",
        )

    def test_regulatory_port_act_list_is_noise(self) -> None:
        self.assert_noise(
            "Приказ Министерства транспорта Российской Федерации об утверждении обязательных постановлений "
            "в морском порту. Распоряжение капитана морского порта о фактических глубинах.",
            "Нормативные документы",
            "vessels",
        )

    def test_waste_definition_is_not_warehouse_evidence(self) -> None:
        self.assert_noise(
            "Складирование отходов на срок не более чем одиннадцать месяцев в целях их дальнейшей обработки, "
            "утилизации и обезвреживания.",
            "Термины и определения",
            "warehouses",
        )

    def test_security_access_control_is_noise(self) -> None:
        self.assert_noise(
            "Въезды на территорию ОТИ оборудованы шлагбаумами и инженерно-техническими средствами ОТБ, "
            "препятствующими движению лиц до окончания проведения досмотра.",
            "Транспортная безопасность",
            "equipment",
        )

    def test_grounding_and_secondary_protection_are_noise(self) -> None:
        self.assert_noise(
            "Защитное заземление, уравнивание потенциалов и двойная изоляция. Боковые поверхности бетонных "
            "конструкций обмазать горячим битумом для вторичной защиты.",
            "Инженерные решения",
            "technology",
        )

    def test_controller_description_is_generic_automation_noise(self) -> None:
        self.assert_noise(
            "В основе системы находится программируемый промышленный контроллер, который по заданному алгоритму "
            "управляет технологическим оборудованием и выполняет диагностику текущего состояния оборудования.",
            "Автоматизация технологических процессов",
            "technology",
        )

    def test_vessel_ice_manoeuvre_rules_are_general_port_noise(self) -> None:
        self.assert_noise(
            "Скорость, угол подхода судов к причалам, число и мощность буксиров устанавливаются в зависимости "
            "от сложности ледовой обстановки и регламентируются обязательными постановлениями.",
            "Правила плавания",
            "vessels",
        )

    def test_electricity_consumers_are_auxiliary_noise(self) -> None:
        self.assert_noise(
            "Основными потребителями электрической энергии являются асинхронные двигатели переменного тока "
            "технологического оборудования.",
            "Электроснабжение",
            "technology",
        )

    def test_restricted_zone_location_text_is_noise(self) -> None:
        self.assert_noise(
            "Земельный участок полностью расположен в границах зоны с особыми условиями использования территории, "
            "территории объекта культурного наследия, публичного сервитута.",
            "Сведения о земельном участке",
            "location",
        )

    def test_pump_troubleshooting_instruction_is_noise(self) -> None:
        self.assert_noise(
            "Проверить легкость вращения вала двигателя, при заклинивании устранить неисправность; при обратном "
            "вращении поменять любые две фазы местами в шкафу управления; спустить воздух из насоса.",
            "Инструкция по эксплуатации насоса",
            "equipment",
        )

    def test_noise_table_is_not_rail_evidence(self) -> None:
        self.assert_noise(
            "Источники шума внутри помещения: уровни звукового давления, дБ, по октавным полосам. "
            "Вспомогательный двигатель судна.",
            "Расчет шума",
            "rail",
        )

    def test_climate_tail_is_not_berth_evidence(self) -> None:
        self.assert_noise(
            "Суточный максимум осадков составил 103 мм. Снежный покров в районе строительства характеризуется "
            "неустойчивостью.",
            "Климат",
            "berths",
        )


if __name__ == "__main__":
    unittest.main()
