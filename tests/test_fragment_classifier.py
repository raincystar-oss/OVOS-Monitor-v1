import unittest

from ovos_monitor.pipeline.fragment_classifier import classify_project_fragment


class FragmentClassifierTests(unittest.TestCase):
    def test_location_is_core_evidence_not_background(self) -> None:
        result = classify_project_fragment(
            fragment_text=(
                "Объект расположен в акватории морского порта Ростов-на-Дону "
                "на земельном участке с кадастровым номером 61:44:0000000:1."
            ),
            selection_reason="positive_heading;section_first",
            parse_quality="text",
            section_heading="Местоположение объекта",
            section_type="location",
            document_role_rank="primary",
        )

        self.assertEqual(result.topic_primary, "location")
        self.assertEqual(result.fragment_role, "core_evidence")
        self.assertEqual(result.fact_extraction_mode, "rule_extract")
        self.assertEqual(result.evidence_priority, "must_include")
        self.assertIn("object_location", result.fact_candidate_types)

    def test_environmental_context_is_noise(self) -> None:
        result = classify_project_fragment(
            fragment_text=(
                "Климат района характеризуется умеренно-континентальными условиями. "
                "Геология и гидрология территории описаны по данным инженерных изысканий."
            ),
            selection_reason="positive_heading;section_first",
            parse_quality="text",
            section_heading="Климатическая характеристика района",
            section_type=None,
            document_role_rank="primary",
        )

        self.assertEqual(result.topic_primary, "environmental_noise")
        self.assertEqual(result.fragment_role, "noise")
        self.assertEqual(result.fact_extraction_mode, "skip")
        self.assertEqual(result.evidence_priority, "exclude")

    def test_rail_and_equipment_are_supporting_evidence(self) -> None:
        result = classify_project_fragment(
            fragment_text=(
                "Подача вагонов осуществляется по железнодорожному подъездному пути. "
                "Разгрузка выполняется через вагонопрокидыватель и систему конвейеров."
            ),
            selection_reason="topic_signal",
            parse_quality="text",
            section_heading="Описание технологического процесса",
            section_type=None,
            document_role_rank="primary",
        )

        self.assertIn(result.topic_primary, {"rail", "equipment"})
        self.assertEqual(result.fragment_role, "supporting_evidence")
        self.assertEqual(result.fact_extraction_mode, "keep_as_text_evidence")
        self.assertEqual(result.llm_action, "brief")

    def test_berth_characteristics_are_not_primary_cargo(self) -> None:
        result = classify_project_fragment(
            fragment_text=(
                "1. Причал № 30. Назначение – перевалка зерновых грузов. "
                "Конструктивный тип сооружения – вертикальная стенка на деревянном основании. "
                "Длина – 230,0 м, ширина – 20,0 м, отметка дна проектная – минус 5,60 м. "
                "Тип фундамента – деревянные сваи. Реконструкция причала предусматривает "
                "устройство новой лицевой стенки из стального шпунта."
            ),
            selection_reason="topic_signal",
            parse_quality="text",
            section_heading="Краткая техническая характеристика объекта",
            section_type=None,
            document_role_rank="primary",
        )

        self.assertEqual(result.topic_primary, "berths")
        self.assertIn("cargo", result.topic_secondary)
        self.assertEqual(result.fragment_role, "supporting_evidence")
        self.assertEqual(result.fact_extraction_mode, "keep_as_text_evidence")

    def test_project_sequence_is_project_composition_not_berths(self) -> None:
        result = classify_project_fragment(
            fragment_text=(
                "Реконструкция причала № 30 с устройством новой лицевой стенки "
                "из стального шпунта; существующих отгрузочных башен поз. 87, 88, 89 "
                "и соединяющих их галерей предусматривается осуществлять в следующей "
                "последовательности."
            ),
            selection_reason="section_block",
            parse_quality="text",
            section_heading="Описание технологических решений",
            section_type="technology",
            document_role_rank="primary",
        )

        self.assertEqual(result.topic_primary, "project_composition")
        self.assertEqual(result.fragment_role, "supporting_evidence")
        self.assertEqual(result.fact_extraction_mode, "keep_as_text_evidence")

    def test_project_scope_with_berth_towers_and_galleries_is_project_composition(self) -> None:
        result = classify_project_fragment(
            fragment_text=(
                "Реконструкция причала № 30 с устройством новой лицевой стенки "
                "из стального шпунта; существующих отгрузочных башен поз. 87, 88, 89 "
                "и соединяющих их галерей поз. 190, 191."
            ),
            selection_reason="section_block",
            parse_quality="text",
            section_heading="Цель реализации планируемой хозяйственной деятельности",
            section_type="technology",
            document_role_rank="primary",
        )

        self.assertEqual(result.topic_primary, "project_composition")
        self.assertEqual(result.fragment_role, "supporting_evidence")

    def test_capacity_is_core_rule_extract(self) -> None:
        result = classify_project_fragment(
            fragment_text="Производственная мощность терминала составляет 12 млн тонн в год.",
            selection_reason="capacity_signal",
            parse_quality="text",
            section_heading="Производственная мощность",
            section_type="capacity",
            document_role_rank="primary",
        )

        self.assertEqual(result.topic_primary, "capacity")
        self.assertEqual(result.fragment_role, "core_evidence")
        self.assertEqual(result.fact_extraction_mode, "rule_extract")
        self.assertIn("annual_capacity", result.fact_candidate_types)

    def test_capacity_fragment_with_cargo_mentions_allows_cargo_fact(self) -> None:
        result = classify_project_fragment(
            fragment_text=(
                "Реконструируемый терминал предназначен для перевалки зерновых грузов. "
                "Общий годовой грузооборот составляет не менее 7,5 млн тонн в год."
            ),
            selection_reason="capacity_signal",
            parse_quality="text",
            section_heading="Данные о проектной мощности",
            section_type="capacity",
            document_role_rank="primary",
        )

        self.assertEqual(result.topic_primary, "capacity")
        self.assertIn("cargo_type", result.fact_candidate_types)

    def test_auxiliary_compressor_capacity_is_not_terminal_capacity(self) -> None:
        result = classify_project_fragment(
            fragment_text=(
                "В проекте предусмотрена подача сжатого воздуха от существующей "
                "Компрессорной станции №2, которая снабжена двумя винтовыми "
                "компрессорами Cessato CSA20, а также дополнительным оборудованием. "
                "Производительность компрессорной станции Q=4 м3/мин; рабочее "
                "давление в существующей сети Р=0,6 МПа."
            ),
            selection_reason="capacity_signal",
            parse_quality="text",
            section_heading="Производительность компрессорной станции",
            section_type="capacity",
            document_role_rank="primary",
        )

        self.assertEqual(result.topic_primary, "auxiliary_equipment_noise")
        self.assertEqual(result.fragment_role, "noise")
        self.assertEqual(result.fact_extraction_mode, "skip")
        self.assertEqual(result.evidence_priority, "exclude")

    def test_power_supply_capacity_is_not_terminal_capacity(self) -> None:
        result = classify_project_fragment(
            fragment_text=(
                "Источник бесперебойного питания предназначен для питания оборудования "
                "с высокой плотностью мощности. При нормальном напряжении мощность, "
                "потребляемая нагрузкой, проходит через выпрямитель ИБП."
            ),
            selection_reason="capacity_signal",
            parse_quality="text",
            section_heading="Электроснабжение",
            section_type="capacity",
            document_role_rank="primary",
        )

        self.assertEqual(result.topic_primary, "auxiliary_equipment_noise")
        self.assertEqual(result.fragment_role, "noise")
        self.assertEqual(result.fact_extraction_mode, "skip")

    def test_auxiliary_engineering_networks_are_noise(self) -> None:
        result = classify_project_fragment(
            fragment_text=(
                "Устройство фундаментной плиты под КНС, монтаж насосной станции "
                "заводской готовности и прокладка сетей водоотведения."
            ),
            selection_reason="section_block",
            parse_quality="text",
            section_heading="Инженерные сети",
            section_type="equipment",
            document_role_rank="primary",
        )

        self.assertEqual(result.topic_primary, "auxiliary_equipment_noise")
        self.assertEqual(result.fragment_role, "noise")
        self.assertEqual(result.evidence_priority, "exclude")

    def test_general_port_navigation_context_is_noise(self) -> None:
        result = classify_project_fragment(
            fragment_text=(
                "Морской порт открыт для навигации круглый год. В акватории морского "
                "порта расположены основной и дополнительные фарватеры. Во время "
                "стоянки суда несут постоянную радиовахту."
            ),
            selection_reason="section_block",
            parse_quality="text",
            section_heading="Организация плавания судов в морском порту",
            section_type="location",
            document_role_rank="primary",
        )

        self.assertEqual(result.topic_primary, "general_port_context_noise")
        self.assertEqual(result.fragment_role, "noise")
        self.assertEqual(result.evidence_priority, "exclude")

    def test_labor_safety_cargo_mentions_are_noise(self) -> None:
        result = classify_project_fragment(
            fragment_text=(
                "Мероприятия по охране труда направлены на сокращение воздействия "
                "опасных и вредных факторов. К таким факторам относятся перемещение "
                "груза вручную, зерновая пыль, шум и вибрация."
            ),
            selection_reason="section_block",
            parse_quality="text",
            section_heading="Охрана труда",
            section_type="cargo",
            document_role_rank="primary",
        )

        self.assertEqual(result.topic_primary, "auxiliary_equipment_noise")
        self.assertEqual(result.fragment_role, "noise")
        self.assertEqual(result.evidence_priority, "exclude")

    def test_generic_automation_context_is_noise(self) -> None:
        result = classify_project_fragment(
            fragment_text=(
                "Объем и уровень автоматизации производственных процессов принят "
                "с учетом организации производства. Уровень автоматизации определяют "
                "по формуле. В целях повышения производительности предусматривается "
                "система автоматизированного управления технологическими процессами."
            ),
            selection_reason="section_block",
            parse_quality="text",
            section_heading="Автоматизация технологических процессов",
            section_type="technology",
            document_role_rank="primary",
        )

        self.assertEqual(result.topic_primary, "auxiliary_equipment_noise")
        self.assertEqual(result.fragment_role, "noise")
        self.assertEqual(result.evidence_priority, "exclude")

    def test_emission_table_is_noise_not_capacity(self) -> None:
        result = classify_project_fragment(
            fragment_text=(
                "Таблица 11. Параметры источников выбросов загрязняющих веществ. "
                "Валовый выброс по источнику т/год, код вещества, наименование вещества."
            ),
            selection_reason="capacity_signal",
            parse_quality="text",
            section_heading="Оценка воздействия на атмосферный воздух",
            section_type=None,
            document_role_rank="secondary",
        )

        self.assertEqual(result.topic_primary, "environmental_noise")
        self.assertEqual(result.fragment_role, "noise")

    def test_contact_address_block_is_not_location_evidence(self) -> None:
        result = classify_project_fragment(
            fragment_text=(
                "Полное наименование организации: Общество с ограниченной ответственностью «Проектный центр». "
                "Сокращенное наименование: ООО «Проектный центр». Юридический адрес: 119607, г. Москва. "
                "Телефон: +7, e-mail: info@example.org."
            ),
            selection_reason="section_block",
            parse_quality="text",
            section_heading="Сведения о разработчике документации",
            section_type="location",
            document_role_rank="primary",
        )

        self.assertEqual(result.topic_primary, "general_port_context_noise")
        self.assertEqual(result.fragment_role, "noise")
        self.assertEqual(result.evidence_priority, "exclude")

    def test_geology_description_is_not_location_evidence(self) -> None:
        result = classify_project_fragment(
            fragment_text=(
                "3.3 Рельеф и геологическое строение. В геоморфологическом отношении участок изысканий "
                "приурочен к пойме р. Фиагдон. Поверхность участка сложена аллювиальными суглинками."
            ),
            selection_reason="section_block",
            parse_quality="text",
            section_heading="Рельеф и геологическое строение",
            section_type="location",
            document_role_rank="primary",
        )

        self.assertEqual(result.topic_primary, "environmental_noise")
        self.assertEqual(result.fragment_role, "noise")

    def test_process_text_with_gross_turnover_word_without_number_is_not_capacity(self) -> None:
        result = classify_project_fragment(
            fragment_text=(
                "Схема выгрузки светлых нефтепродуктов на нефтебазу с причала. Нефтебаза относится "
                "к перевалочным, крупным по объему грузооборотам базам и обеспечивает перегрузку нефтепродуктов."
            ),
            selection_reason="section_block",
            parse_quality="text",
            section_heading="Схема выгрузки светлых нефтепродуктов",
            section_type="capacity",
            document_role_rank="primary",
        )

        self.assertNotEqual(result.topic_primary, "capacity")
        self.assertIn(result.topic_primary, {"cargo", "technology"})


if __name__ == "__main__":
    unittest.main()
