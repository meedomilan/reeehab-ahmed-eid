import unittest
from collections import deque

from main import Bar, MarketState, Scanner, bollinger, ema, macd, rsi


class DummySession:
    pass


class Tests(unittest.TestCase):
    def test_indicators(self):
        values = [float(i) for i in range(1, 261)]
        self.assertEqual(len(ema(values, 20)), len(values))
        line, sig, hist = macd(values)
        self.assertEqual(len(line), len(values))
        self.assertGreater(rsi(values), 99)
        basis, upper, lower = bollinger(values)
        self.assertGreater(upper, basis)
        self.assertLess(lower, basis)

    def test_dedupe_per_candle(self):
        state = MarketState()
        self.assertTrue(state.mark_once(1000, "buy"))
        self.assertFalse(state.mark_once(1000, "buy"))
        self.assertTrue(state.mark_once(2000, "buy"))
        self.assertTrue(state.mark_once(1000, "sell"))

    def test_strength_labels(self):
        scanner = Scanner(DummySession())
        self.assertEqual(scanner.strength_label(50), "ضعيفة")
        self.assertEqual(scanner.strength_label(65), "متوسطة")
        self.assertEqual(scanner.strength_label(80), "قوية")
        self.assertEqual(scanner.strength_label(93), "قوية جدًا")
        self.assertEqual(scanner.strength_label(99), "احترافية")

    def test_evaluation_has_scores(self):
        scanner = Scanner(DummySession())
        state = MarketState()
        for i in range(259):
            p = 100 + i * 0.1
            state.bars.append(Bar(i * 60000, p, p + 1, p - 1, p + 0.5, 1000 + i, True))
        state.current = Bar(259 * 60000, 126, 129, 125, 128, 2000, False)
        result = scanner.evaluate(state)
        self.assertIsNotNone(result)
        self.assertGreaterEqual(result.bull_score, 0)
        self.assertLessEqual(result.bull_score, 100)
        self.assertGreaterEqual(result.trend_score, 0)
        self.assertLessEqual(result.trend_score, 100)


if __name__ == "__main__":
    unittest.main()
