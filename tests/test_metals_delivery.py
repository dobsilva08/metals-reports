import unittest

from run_all import send_reports


class MetalsDeliveryEvidenceTests(unittest.TestCase):
    def test_delivery_requires_telegram_message_id(self):
        def send(_):
            return {"ok": True, "result": {"message_id": 501}}

        delivered, ids, errors = send_reports(["OURO"], ["report"], send)
        self.assertEqual(delivered, {"OURO"})
        self.assertEqual(ids, {"OURO": 501})
        self.assertEqual(errors, [])

    def test_ok_true_without_message_id_is_not_delivered(self):
        def send(_):
            return {"ok": True, "result": {}}

        delivered, ids, errors = send_reports(["PRATA"], ["report"], send)
        self.assertEqual(delivered, set())
        self.assertEqual(ids, {})
        self.assertEqual(len(errors), 1)
        self.assertIn("message_id", errors[0])

    def test_ok_false_is_not_delivered(self):
        def send(_):
            return {"ok": False, "description": "rejected"}

        delivered, ids, errors = send_reports(["COBRE"], ["report"], send)
        self.assertEqual(delivered, set())
        self.assertEqual(ids, {})
        self.assertEqual(len(errors), 1)

    def test_exception_is_not_delivered(self):
        def send(_):
            raise TimeoutError("timeout")

        delivered, ids, errors = send_reports(["OURO"], ["report"], send)
        self.assertEqual(delivered, set())
        self.assertEqual(ids, {})
        self.assertIn("timeout", errors[0])

    def test_multiple_assets_keep_individual_message_ids(self):
        responses = iter([101, 202])

        def send(_):
            return {"ok": True, "result": {"message_id": next(responses)}}

        delivered, ids, errors = send_reports(
            ["OURO", "PRATA"], ["gold report", "silver report"], send
        )
        self.assertEqual(delivered, {"OURO", "PRATA"})
        self.assertEqual(ids, {"OURO": 101, "PRATA": 202})
        self.assertEqual(errors, [])

    def test_asset_report_count_must_match(self):
        with self.assertRaises(ValueError):
            send_reports(["OURO", "PRATA"], ["only one"], lambda _: None)


if __name__ == "__main__":
    unittest.main()
