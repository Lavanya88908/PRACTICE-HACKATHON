import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock

import pandas as pd

from ingestion import PAY, filename, generate_batches, upload_batch


class IngestionTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.first = self.root / "batch_001"
        self.second = self.root / "batch_002"
        ids = [str(i) for i in range(2000)]
        for entity, data in {
            "orders": dict(order_id=ids, order_purchase_timestamp="2017-01-01 00:00:00"),
            "order_items": dict(order_id=ids, price="1.00"),
            "customers": dict(customer_id=ids, customer_zip_code_prefix="00123"),
            PAY: dict(order_id=ids, payment_sequential="1", payment_value="1.00"),
        }.items():
            pd.DataFrame(data).to_csv(self.root / filename(entity), index=False)
        self.original = {p: p.read_bytes() for p in self.root.glob("*.csv")}
        self.rows = generate_batches(self.root, 42, self.root)

    def test_split_and_injections(self):
        def read(folder, entity):
            return pd.read_csv(folder / filename(entity), dtype=str, keep_default_na=False)

        for entity in ("orders", "order_items", "customers"):
            pd.testing.assert_frame_equal(read(self.root, entity), read(self.first, entity))
        first = read(self.first, PAY)
        late = read(self.second, PAY)
        self.assertEqual(len(first), 1800)
        self.assertEqual(len(late), 214)
        self.assertEqual(set(first.order_id) | set(late.order_id[:200]),
                         set(read(self.root, PAY).order_id))
        self.assertTrue(set(late.order_id[:200]).isdisjoint(first.order_id))
        self.assertTrue(late.iloc[200:210].order_id.isin(first.order_id).all())
        self.assertFalse(late.iloc[210:212].order_id.isin(read(self.root, PAY).order_id).any())
        self.assertEqual((late.order_id == "").sum(), 1)
        self.assertEqual((late.payment_value == "0.00").sum(), 1)
        self.assertEqual(read(self.second, "order_items").price.tolist(), ["-1.00"])
        self.assertEqual(read(self.second, "orders").order_purchase_timestamp.tolist(), ["bad-date"])

    def test_repeatable_and_read_only_source(self):
        before = {p: p.read_bytes() for p in self.root.glob("*/*.csv")}
        self.assertEqual(generate_batches(self.root, 42, self.root), self.rows)
        for path, data in (before | self.original).items():
            self.assertEqual(path.read_bytes(), data)
        with self.assertRaises(ValueError):
            generate_batches(self.first, 42, self.root)

    def test_replay(self):
        client = Mock()
        client.upload_blob.return_value.url = "https://example.test/manifest.json"
        runs = []
        for _ in range(2):
            upload_batch(self.second, "batch_002", container=client)
            calls = client.upload_blob.call_args_list
            self.assertEqual(len(calls), 4)
            doc = json.loads(calls[-1].args[1])
            prefix = "batch_002/" + doc["run_id"] + "/"
            self.assertEqual(calls[-1].args[0], prefix + "manifest.json")
            for call, entry in zip(calls, doc["files"]):
                self.assertEqual(call.args[0], prefix + entry["path"])
                self.assertFalse(call.kwargs["overwrite"])
            runs.append((prefix, [c.args[1] for c in calls[:-1]]))
            client.reset_mock()
        self.assertNotEqual(runs[0][0], runs[1][0])
        self.assertEqual(runs[0][1], runs[1][1])

    def test_failure_blocks_manifest(self):
        client = Mock()
        client.upload_blob.side_effect = [None, OSError("offline")]
        with self.assertRaises(OSError):
            upload_batch(self.second, "batch_002", container=client)
        self.assertTrue(all(c.args[0].endswith(".csv") for c in client.upload_blob.call_args_list))
        client.reset_mock()
        (self.second / filename(PAY)).write_bytes(b"broken")
        with self.assertRaisesRegex(ValueError, "Checksum"):
            upload_batch(self.second, "batch_002", container=client)
        client.upload_blob.assert_not_called()
