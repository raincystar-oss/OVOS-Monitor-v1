import unittest

from ovos_monitor.pipeline.document_identity import detect_document_identity_mismatch


class DocumentIdentityTests(unittest.TestCase):
    def test_flags_est_bundle_under_port_logistic_notice(self) -> None:
        result = detect_document_identity_mismatch(
            announcement_title=(
                "Обоснование деятельности ООО «Порт Логистик» по перегрузке угля "
                "в порту Выборг, Ленинградской области"
            ),
            announcement_customer="порт логистик",
            document_name="Том 1_ПЗ_ЕСТ_goal.pdf",
            document_text=(
                "Заказчик: ООО «Европейский серный терминал». "
                "Обоснование деятельности ООО «Европейский серный терминал» "
                "по перегрузке технической серы и минеральных удобрений "
                "в морском порту Усть-Луга."
            ),
        )

        self.assertTrue(result.is_mismatch)
        self.assertEqual(result.reason, "organization_mismatch")
        self.assertIn("европейский серный терминал", result.signals["strong_different_orgs"])

    def test_does_not_flag_matching_customer_with_missing_port(self) -> None:
        result = detect_document_identity_mismatch(
            announcement_title="Реконструкция терминала ООО «РПК НОРД»",
            announcement_customer="ООО «РПК НОРД»",
            document_name="Том 1.pdf",
            document_text="Заказчик: ООО «РПК НОРД». Проектная документация терминала.",
        )

        self.assertFalse(result.is_mismatch)

    def test_flags_port_and_cargo_mismatch_when_org_is_absent(self) -> None:
        result = detect_document_identity_mismatch(
            announcement_title="Перегрузка угля в порту Выборг",
            announcement_customer=None,
            document_name="Материалы ОВОС.pdf",
            document_text=(
                "Проект предусматривает перегрузку технической серы и минеральных "
                "удобрений в морском порту Усть-Луга."
            ),
        )

        self.assertTrue(result.is_mismatch)
        self.assertEqual(result.reason, "port_and_cargo_mismatch")


if __name__ == "__main__":
    unittest.main()
