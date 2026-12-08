import unittest

from engine.memory import DataOpsMemory


class DataOpsMemoryTests(unittest.TestCase):
    def test_error_description_uses_field_names_without_payload_values(self):
        memory = DataOpsMemory(database_url="unused", embedder=lambda text: [])
        event = {
            "error_category": "SCHEMA_DRIFT_REQUIRED",
            "error_message": "'user_id' is a required property",
            "raw_data": {
                "uid": 777,
                "customer_email": "private@example.test",
            },
        }

        description = memory._build_sanitized_summary(event)

        self.assertIn("customer_email", description)
        self.assertIn("uid", description)
        self.assertNotIn("private@example.test", description)
        self.assertNotIn("777", description)
        self.assertNotIn("user_id' is a required property", description)

    def test_embedding_requires_exact_vector_dimensions(self):
        memory = DataOpsMemory(
            database_url="unused",
            embedder=lambda text: [0.0] * 384,
        )

        self.assertEqual(len(memory._embed("schema error")), 384)

        invalid = DataOpsMemory(
            database_url="unused",
            embedder=lambda text: [0.0],
        )
        with self.assertRaisesRegex(ValueError, "384 dimensions"):
            invalid._embed("schema error")

    def test_structural_sha256_is_stable_and_includes_error_type(self):
        memory = DataOpsMemory(database_url="unused", redis_client=object())
        first = {
            "error_category": "SCHEMA_DRIFT_REQUIRED",
            "error_type": "ValidationError",
            "raw_data": {"uid": 1, "order_id": 2},
        }
        same_structure = {
            "error_category": "SCHEMA_DRIFT_REQUIRED",
            "error_type": "ValidationError",
            "raw_data": {"order_id": 999, "uid": 888},
        }
        other_error_type = {
            **first,
            "error_type": "TypeError",
        }

        fingerprint = memory.get_fingerprint(first)

        self.assertEqual(len(fingerprint), 64)
        self.assertEqual(fingerprint, memory.get_fingerprint(same_structure))
        self.assertNotEqual(fingerprint, memory.get_fingerprint(other_error_type))


if __name__ == "__main__":
    unittest.main()
