import sys, os, unittest
sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
from app import indicators, score_market

def sample_klines():
    rows=[]
    p=100
    for i in range(120):
        p += 0.15
        rows.append([i, str(p-0.1), str(p+0.3), str(p-0.3), str(p), "1000", i+1])
    return rows

class IndicatorTests(unittest.TestCase):
    def test_indicators_have_expected_fields(self):
        x=indicators(sample_klines())
        for key in ("price","rsi","ema9","ema21","ema50","macd","volume_ratio"):
            self.assertIn(key,x)
        self.assertGreater(x["price"],0)
        self.assertTrue(0 <= x["rsi"] <= 100)

    def test_score_is_bounded(self):
        s=score_market("TESTUSDT",sample_klines())
        self.assertGreaterEqual(s["score"],0)
        self.assertLessEqual(s["score"],100)
        self.assertIn("symbol",s)

if __name__ == "__main__": unittest.main()
