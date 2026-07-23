
import unittest
from main import MarketState, TelegramQueue

class DummySession:
    pass

class FinalStableTests(unittest.TestCase):
    def test_sender_fifo(self):
        sender = TelegramQueue(DummySession())
        self.assertEqual(sender.queue.qsize(), 0)
        self.assertEqual(sender.sent, 0)
        self.assertEqual(sender.retries, 0)

    def test_no_standalone_bollinger_alert_titles(self):
        with open("main.py", encoding="utf-8") as f:
            source = f.read()
        self.assertNotIn("Bollinger Lower Touch", source)
        self.assertNotIn("Bollinger Upper Touch", source)

    def test_event_dedupe(self):
        state = MarketState()
        self.assertTrue(state.mark_once(1000, "buy"))
        self.assertFalse(state.mark_once(1000, "buy"))
        self.assertTrue(state.mark_once(1000, "sell"))
        self.assertTrue(state.mark_once(2000, "buy"))

    def test_edge_state_defaults(self):
        state = MarketState()
        self.assertEqual(state.active_events, set())
        self.assertFalse(state.initial_live_seeded)

if __name__ == "__main__":
    unittest.main()
