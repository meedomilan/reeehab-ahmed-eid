import pathlib
import unittest

class IsolationTests(unittest.TestCase):
    def test_no_standalone_bollinger_touch_messages(self):
        text = pathlib.Path("main.py").read_text(encoding="utf-8").lower()
        forbidden = [
            "bollinger lower touch",
            "bollinger upper touch",
            "lower touch 🟢",
            "upper touch 🔴",
        ]
        for phrase in forbidden:
            self.assertNotIn(phrase, text)

    def test_required_signal_titles_exist(self):
        text = pathlib.Path("main.py").read_text(encoding="utf-8")
        required = [
            "GOLDEN BULLISH — LIVE",
            "GOLDEN BEARISH — LIVE",
            "GOLDEN BULLISH — CONFIRMED",
            "GOLDEN BEARISH — CONFIRMED",
            "BUY SIGNAL — LIVE",
            "SELL SIGNAL — LIVE",
            "STRONG BUY",
            "STRONG SELL",
            "تحققت جميع شروط الصعود",
            "تحققت جميع شروط الهبوط",
        ]
        for phrase in required:
            self.assertIn(phrase, text)

if __name__ == "__main__":
    unittest.main()
