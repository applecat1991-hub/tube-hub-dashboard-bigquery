"""Revenue charts: page wiring and wording. The drawing itself is checked in a browser."""
import re, unittest
from pathlib import Path
R = Path(__file__).resolve().parents[1]
HTML = (R / 'public/index.html').read_text(encoding='utf-8')
JS = (R / 'public/revenue_charts.js').read_text(encoding='utf-8')
SQL = (R / 'sql/bi/kpi.sql').read_text(encoding='utf-8')


class Charts(unittest.TestCase):
    def test_wired(self):
        self.assertEqual(HTML.count('<script src="/revenue_charts.js"></script>'), 1)
        self.assertEqual(HTML.count('window.renderRevenueCharts();'), 1)
        self.assertIn("@app.get('/revenue_charts.js')", (R / 'app.py').read_text(encoding='utf-8'))
        for i in ('dailyMetrics', 'revMetrics', 'iapMetrics'):
            self.assertEqual(HTML.count(f'id="{i}"'), 1, i)

    def test_every_tab_with_a_chart_loads_the_kpi_rows(self):
        sets = re.search(r'const tabDatasets=\{(.*?)\};', HTML, re.S).group(1)
        for tab in ('daily', 'revenue', 'iap'):
            self.assertIn("'bi_kpi'", re.search(tab + r':\[(.*?)\]', sets).group(1), tab)
        self.assertIn('SELECT *', SQL)

    def test_says_what_the_iap_figure_leaves_out(self):
        for words in ('chưa trừ phí Google Play', 'chưa cộng gia hạn, chưa trừ hoàn tiền', 'giao dịch chờ thanh toán', 'không cộng vào doanh thu', 'tạm tính'):
            self.assertIn(words, JS)

    def test_every_chart_hides_its_details_when_the_mouse_leaves(self):
        # One shared rule. A chart with its own mouse or focus handling is how details used to stay on screen.
        crash = (R / 'public/crashlytics.js').read_text(encoding='utf-8')
        self.assertEqual(HTML.count('function chartHover('), 1)
        self.assertEqual(HTML.count('\n chartHover(svg,'), 1)
        for name, code in (('revenue', JS), ('crashlytics', crash)):
            self.assertEqual(code.count('chartHover(svg,') + code.count("chartHover(el.querySelector('svg'),"), 1, name)
        self.assertEqual(HTML.count('function placeTip('), 1)   # one place decides where details go: outside the drawing
        for code in (JS, crash):
            self.assertNotIn('style.left', code)
        for code in (HTML, JS, crash):
            for own in ("'pointerenter'", "addEventListener('focus'", "'mouseover'", "'mouseenter'"):
                self.assertNotIn(own, code)

    def test_viewer_token_is_read_only_and_never_sent_to_our_server(self):
        self.assertEqual(HTML.count("addScope('https://www.googleapis.com/auth/analytics.readonly')"), 1)
        self.assertEqual(HTML.count('addScope('), 1)
        self.assertEqual(re.findall(r"Bearer ' \+ token", JS), ["Bearer ' + token"])
        self.assertIn("fetch('https://analyticsdata.googleapis.com/v1beta/properties/'", JS)
        self.assertIn('window.forgetAnalytics();', HTML)   # cleared at sign-out


if __name__ == '__main__':
    unittest.main()
