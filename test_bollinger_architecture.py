
import unittest
from main import MarketState, TelegramQueue

class DummySession:
    pass

class ArchitectureTests(unittest.TestCase):
    def test_fifo_queue_like_bollinger(self):
        q = TelegramQueue(DummySession())
        self.assertEqual(q.queue.qsize(), 0)
        self.assertEqual(q.sent, 0)

    def test_edge_state_fields(self):
        state = MarketState()
        self.assertFalse(state.initial_live_seeded)
        self.assertEqual(state.active_events, set())

    def test_no_standalone_touch_titles(self):
        source = open("main.py", encoding="utf-8").read()
        self.assertNotIn("Bollinger Lower Touch", source)
        self.assertNotIn("Bollinger Upper Touch", source)

    def test_dedupe_same_event_same_candle(self):
        state = MarketState()
        self.assertTrue(state.mark_once(1000, "buy"))
        self.assertFalse(state.mark_once(1000, "buy"))
        self.assertTrue(state.mark_once(2000, "buy"))

if __name__ == "__main__":
    unittest.main()
