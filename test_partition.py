from pathlib import Path
import tempfile
import unittest
from demo import main
from partition import Conflict, Node, Router


class PartitionTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.nodes = [Node(self.root / tag) for tag in ('left', 'right')]
        self.router = Router(self.root / 'routing', self.route)

    def route(self, node, layout, bucket, key, text):
        if text is None:
            return self.nodes[node].get(layout, bucket, key)
        return self.nodes[node].put(layout, bucket, key, text)

    def test_http_concurrent_migration(self):
        main()

    def test_conflicting_destination_cannot_switch_reads(self):
        self.router.put(1, 'original')
        self.nodes[0].put(4, 1, 1, 'different')
        self.router.begin()
        with self.assertRaises(Conflict):
            self.router.migrate()
        reopened = Router(self.root / 'routing', self.route)
        self.assertEqual(reopened.status(), {'phase': 'copy'})
        self.assertEqual(reopened.get(1), {'text': 'original', 'layout': 2, 'bucket': 1})

    def test_partial_write_remains_unconfirmed_and_replays_after_reopen(self):
        self.router.begin()
        def failing(node, layout, bucket, key, text):
            if layout == 4:
                raise OSError('temporary destination outage')
            return self.route(node, layout, bucket, key, text)
        self.router.route = failing
        with self.assertRaises(OSError):
            self.router.put(1, 'capture')
        self.assertEqual(self.nodes[1].get(2, 1, 1), {'text': 'capture'})
        reopened = Router(self.root / 'routing', self.route)
        with self.assertRaises(KeyError):
            reopened.get(1)
        with self.assertRaises(Conflict):
            reopened.put(1, 'changed')
        reopened.put(1, 'capture')
        reopened.migrate()
        self.assertEqual(reopened.get(1), {'text': 'capture', 'layout': 4, 'bucket': 1})
