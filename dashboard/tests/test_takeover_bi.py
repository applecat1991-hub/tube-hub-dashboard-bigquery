"""Contract tests for the 2026-11-25 takeover BI layer (static; live parity evidence is in evidence/phase4)."""
from pathlib import Path
import ast, re, unittest
R = Path(__file__).resolve().parents[1]
HTML = (R / 'public/index.html').read_text(encoding='utf-8')
APP = (R / 'app.py').read_text(encoding='utf-8')
WRITE = re.compile(r'\b(INSERT|UPDATE|DELETE|MERGE|CREATE|ALTER|DROP|CALL|TRUNCATE)\b', re.I)

def code(sql):
    return '\n'.join(l for l in sql.splitlines() if not l.lstrip().startswith('--'))

class TakeoverBI(unittest.TestCase):
    def test_all_dashboard_sql_read_only(self):
        for f in list((R / 'sql').glob('*.sql')) + list((R / 'sql/bi').glob('*.sql')):
            self.assertIsNone(WRITE.search(code(f.read_text())), f.name)

    def test_daily_reads_bi_layer_not_raw_views(self):
        s = code((R / 'sql/01_daily_overview.sql').read_text())
        self.assertIn('vm_analytics.bi_daily_kpi', s)
        for banned in ('v_event_semantic', 'v_data_watermark', 'events_*'):
            self.assertNotIn(banned, s)
        self.assertIn('data_status', s)

    def test_weekly_no_longer_uses_frozen_cache(self):
        s = code((R / 'sql/08_weekly_learning_materialized.sql').read_text())
        self.assertNotIn('r4_daily_overview_cache_v1', s)
        self.assertIn('bi_daily_kpi', s)

    def test_bi_endpoints_authenticated_and_capped(self):
        tree = ast.parse(APP)
        fn = {n.name: n for n in tree.body if isinstance(n, ast.FunctionDef)}
        deco = [ast.unparse(d) for d in fn['read_bi'].decorator_list]
        self.assertIn('require_firebase_auth', deco)
        self.assertIn('BI_MAX_BYTES = 256 * 1024 ** 2', APP)
        for n in ('kpi', 'quality', 'ads', 'iap', 'segments', 'drivers', 'adsstrat', 'anomalies', 'insights', 'ml', 'cost', 'status'):
            self.assertTrue((R / 'sql/bi' / f'{n}.sql').exists(), n)

    def test_health_path_not_reserved_and_no_business_metrics(self):
        self.assertIn("@app.get('/api/health')", APP)
        body = APP[APP.index('def api_health'):APP.index("@app.get('/healthz')")]
        for metric in ('dau', 'revenue', 'new_users'):
            self.assertNotIn(metric, body.lower())

    def test_public_html_has_no_private_numbers(self):
        for n in ('37232', '26811', '24152', '100951', '0.066881', '79404', '0.722'):
            self.assertNotIn(n, HTML)

    def test_tabs_and_routing(self):
        for tab in ('download', 'revenue', 'segments'):
            self.assertIn(f'data-tab="{tab}"', HTML)
            self.assertIn(f'id="{tab}"', HTML)
        self.assertIn("key.startsWith('bi_')?'/api/bi/'", HTML)
        self.assertIn("key==='r3evidence'?'ml-evidence':key", HTML)
        for marker in ('VM_R2_LIFECYCLE_2X7D_20261118', 'VM_R2_WEEKLY_MATERIALIZED_20261120', 'VM_TAKEOVER_BI_20261125'):
            self.assertIn(marker, HTML)

    def test_ml_stays_hold_wording(self):
        self.assertIn('CLOSED/HOLD', HTML)
        self.assertNotIn('ML.PREDICT', (R / 'sql/bi/ml.sql').read_text())

class RetentionGuards(unittest.TestCase):
    def test_no_future_or_unfinalized_cohorts(self):
        s = (R / 'sql/02_retention_cohorts.sql').read_text()
        self.assertIn("c.install_date <= CURRENT_DATE('Asia/Ho_Chi_Minh')", s)
        self.assertIn('c.install_date <= w.finalized_through_date', s)

class RevenueReconciliation(unittest.TestCase):
    def test_revenue_endpoints_and_labels(self):
        for n in ('revenue', 'revrecon'):
            self.assertTrue((R / 'sql/bi' / f'{n}.sql').exists())
        self.assertIn("'revenue', 'revrecon'", APP)
        self.assertIn("revenue_type === 'AD_REVENUE'", HTML)   # ad_revenue_paid primary, ad_impression fallback
        self.assertIn('Gia hạn thuê bao', HTML)
        self.assertIn('Không có dữ liệu', HTML)   # renewals/refunds never rendered as 0

class IntelV2(unittest.TestCase):
    def test_v2_endpoints_registered(self):
        for n in ('freshness', 'periods', 'explain', 'retseg', 'stability', 'dq', 'mleval', 'mlreg', 'findings', 'mlhist'):
            self.assertTrue((R / 'sql/bi' / f'{n}.sql').exists(), n)
            self.assertIn(f"'{n}'", APP)

    def test_no_hardcoded_report_dates(self):
        sp = (R.parent / 'sql/bi/sp_bi_intel_v1.sql').read_text()
        dates = set(re.findall(r"DATE '(\d{4}-\d{2}-\d{2})'", sp))
        self.assertTrue(dates <= {'2026-11-13', '2026-11-20'}, dates)   # documented GA4 export-exclusion window only

    def test_freshness_banner_and_layers(self):
        self.assertIn('id="freshBanner"', HTML)
        for t in ('Dữ liệu mới nhất:', 'Dữ liệu đã chốt đến:', 'Lần cập nhật gần nhất:', 'Trạng thái nguồn:'):
            self.assertIn(t, HTML)
        self.assertIn("const F0=['bi_freshness','bi_periods']", HTML)

    def test_five_questions_and_learning(self):
        for q in ('1. Chỉ số này là gì?', '2. Tốt hay xấu?', '3. Điều gì đã thay đổi?', '4. Nguyên nhân có thể?', '5. Nên làm gì?'):
            self.assertIn(q, HTML)
        self.assertIn('Hệ thống đã học được gì', HTML)
        self.assertIn('Chưa đủ bằng chứng mới', HTML)

if __name__ == '__main__':
    unittest.main()
