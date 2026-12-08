import json
import unittest
from unittest.mock import patch
from evidence import EvidenceError, EvidenceLookup, QUERY, MAX_BYTES, decode


def envelope(n=1):
    return {"query_id": "q1", "bookmark": "sgk:1:fixture", "next_cursor": None,
            "columns": ["source_id", "text"], "rows": [
                [{"type": "vertex_id", "value": i}, {"type": "string", "value": "source"}]
                for i in range(n)]}


class EvidenceTests(unittest.TestCase):
    def client(self, bookmark=None):
        return EvidenceLookup("https://graph.example", "test-token", "ns", "graph", "cell", bookmark)

    def test_bookmark_and_fixed_query(self):
        c = self.client("sgk:1:prior")
        with patch.object(c, "_request", return_value=envelope()) as send:
            self.assertEqual(c.lookup(7)["sources"], [{"source_id": "0", "text": "source"}])
            send.assert_called_once_with({"cell_id": "cell", "query": QUERY, "parameters": {"entity_id": 7}, "page_size": 33, "bookmark": "sgk:1:prior"})

    def test_strong_default(self):
        c = self.client()
        with patch.object(c, "_request", return_value=envelope(0)) as send:
            self.assertEqual(c.lookup(0)["sources"], [])
            self.assertEqual(send.call_args.args[0]["consistency"], "strong")

    def test_invalid_id(self):
        for value in (True, -1, 2**63, "1) DELETE s"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                self.client().lookup(value)

    def test_truncated(self):
        result = decode(envelope(33))
        self.assertTrue(result["truncated"])
        self.assertEqual(len(result["sources"]), 32)

    def test_invalid_envelopes(self):
        for changes in ({"next_cursor": 8}, {"columns": ["text"]}, {"bookmark": None},
                        {"rows": envelope(34)["rows"]}, {"error": {}}, {"query_id": None}):
            with self.subTest(changes=changes), self.assertRaises(EvidenceError):
                decode({**envelope(), **changes})

    def test_bad_cells(self):
        for cell in ({"type": "integer", "value": 0}, {"type": "vertex_id", "value": True}):
            e = envelope(); e["rows"][0][0] = cell
            with self.assertRaises(EvidenceError):
                decode(e)
        e = envelope(); e["rows"][0][1] = {"type": "null"}
        with self.assertRaises(EvidenceError):
            decode(e)
        e = envelope(); e["rows"] *= 2
        with self.assertRaises(EvidenceError):
            decode(e)

    def test_config(self):
        for origin in ("http://graph.example", "https://user:pass@graph.example", "https://graph.example/path"):
            with self.assertRaises(ValueError):
                EvidenceLookup(origin, "token", "ns", "graph", "cell")
        with self.assertRaises(ValueError):
            EvidenceLookup("https://graph.example", "token", "ns", "../graph", "cell")

    def test_http_contract(self):
        with patch("evidence.http.client.HTTPSConnection") as factory:
            conn = factory.return_value
            response = conn.getresponse.return_value
            response.status = 200
            response.read.return_value = json.dumps(envelope()).encode()
            self.client().lookup(3)
            args = conn.request.call_args.args
            self.assertEqual(args[:2], ("POST", "/v1/graphs/graph/query"))
            self.assertEqual(args[3]["X-Graph-Namespace"], "ns")
            self.assertEqual(args[3]["Authorization"], "Bearer test-token")
            response.read.assert_called_once_with(MAX_BYTES + 1)
            conn.close.assert_called_once()

    def test_http_rejection(self):
        with patch("evidence.http.client.HTTPSConnection") as factory:
            conn = factory.return_value
            response = conn.getresponse.return_value
            for status, raw in ((302, b""), (500, b""), (200, b"x" * (MAX_BYTES + 1)), (200, b"not json")):
                response.status, response.read.return_value = status, raw
                with self.subTest(status=status), self.assertRaises(EvidenceError):
                    self.client().lookup(1)
            self.assertEqual(conn.request.call_count, 4)
            self.assertEqual(conn.close.call_count, 4)


if __name__ == "__main__":
    unittest.main()
