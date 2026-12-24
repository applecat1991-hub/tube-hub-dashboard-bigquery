"""Renewals, refunds, unpaid purchases: day split, signs, and every "not available" case. No network."""
import datetime as dt, os, sys, unittest
from pathlib import Path
from unittest import mock
R = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(R))
os.environ.setdefault('ALLOWED_EMAILS', 'a@x.com'); os.environ.setdefault('FIREBASE_WEB_API_KEY', 'k')
try:
    from flask import Flask
    import store_revenue as S
except ImportError:
    S = None


class Answer:
    def __init__(self, rows=(), zone='Etc/GMT+5', code=200, **meta):
        self.status_code, self.body = code, {'rowCount': len(rows), 'metadata': {'currencyCode': 'USD', 'timeZone': zone, **meta},
            'rows': [{'dimensionValues': [{'value': v} for v in d], 'metricValues': [{'value': str(v)} for v in m]} for d, m in rows]}
    def json(self): return self.body
    def raise_for_status(self):
        if self.status_code >= 400: raise RuntimeError(self.status_code)


class Session:
    def __init__(self, *answers): self.answers, self.sent = list(answers), []
    def post(self, url, timeout, json): self.sent.append((url, json)); return self.answers.pop(0)


class Client:
    def __init__(self, rows=(), fail=False): self.rows, self.fail, self.sql = rows, fail, []
    def query(self, sql, location, job_config):
        self.sql.append(sql)
        if self.fail: raise RuntimeError('no table')
        return mock.Mock(result=lambda timeout: self.rows)


@unittest.skipIf(S is None, 'dashboard requirements are not installed')
class Store(unittest.TestCase):
    def test_days_are_vietnam_days_and_refunds_are_amounts(self):
        # Property at UTC-5: 11:00 on 20/12 is 23:00 in Vietnam, 12:00 is already 21/12.
        s = Session(Answer([(['2026122011', 'app_store_subscription_renew'], [2, 10.5, 0]), (['2026122012', 'app_store_subscription_convert'], [1, 3, 0]),
                            (['2026122012', 'app_store_refund'], [1, 0, -4.25]), (['2026122013', 'app_store_refund'], [1, 0, 1]), (['2026122013', 'app_store_subscription_cancel'], [3, 0, 0])]))
        a = S.analytics(s, '1', False)
        self.assertEqual(a, {'status': 'ok', 'rows': [
            {'report_date': '2026-12-20', 'renew_usd': 10.5, 'renew_n': 2, 'refund_usd': 0.0, 'refund_n': 0, 'cancel_n': 0},
            {'report_date': '2026-12-21', 'renew_usd': 3.0, 'renew_n': 1, 'refund_usd': 5.25, 'refund_n': 2, 'cancel_n': 3}]})
        self.assertEqual((len(s.sent), s.sent[0][1]['currencyCode']), (1, 'USD'))

    def test_admob_leaves_out_the_copy_sent_by_the_app(self):
        s = Session(Answer(), Answer([(['2026122011'], [0.5]), (['2026122010'], [0.25])]))
        self.assertEqual(S.analytics(s, '1', True)['rows'][0]['admob_usd'], 0.75)
        self.assertIn("'notExpression': {'filter': {'fieldName': 'adSourceName', 'stringFilter': {'value': 'max'}}}", str(s.sent[1][1]))

    def test_shortened_or_foreign_answers_are_not_passed_off_as_exact(self):
        self.assertEqual(S.analytics(Session(Answer(subjectToThresholding=True)), '1', False)['status'], 'partial')
        with self.assertRaises(ValueError): S.analytics(Session(Answer(currencyCode='VND')), '1', False)
        big = Answer(); big.body['rowCount'] = S.LIMIT + 1
        with self.assertRaises(ValueError): S.analytics(Session(big), '1', False)

    def call(self, session, client, env, times=1):
        with mock.patch.dict(os.environ, env), mock.patch('google.auth.default', return_value=(None, None)), mock.patch('google.auth.transport.requests.AuthorizedSession', return_value=session):
            app = Flask('t'); S.register(app, lambda f: f, lambda: client, 'proj', 'here')
            with self.assertLogs(level='INFO') as log:
                import logging; logging.info('x')
                return [app.test_client().get('/api/store-revenue').json for _ in range(times)][-1]

    def test_no_access_and_errors_are_said_not_hidden(self):
        unpaid = [{'report_date': dt.date(2026, 12, 19), 'n': 1, 'usd': 32.86, 'sub_usd': 0, 'est_usd': None, 'no_price_n': 0}]
        r = self.call(s := Session(Answer(code=403)), Client(unpaid), {'GA4_PROPERTY_ID': '1', 'ADS_FROM_ADMOB': '1'}, times=3)
        self.assertEqual((r['analytics'], r['adsFromAdmob'], len(s.sent)), ({'status': 'no_access', 'rows': []}, False, 1))   # asked once, then remembered
        self.assertEqual(r['pending'], {'status': 'ok', 'rows': [{'report_date': '2026-12-19', 'n': 1, 'usd': 32.86, 'sub_usd': 0.0}]})
        self.assertEqual(r['waiting'], {'status': 'ok', 'rows': [{'report_date': '2026-12-19', 'n': 1, 'usd': 32.86, 'est_usd': 0.0, 'no_price_n': 0}]})
        r = self.call(Session(Answer(code=500)), Client(fail=True), {'GA4_PROPERTY_ID': '1'})
        self.assertEqual((r['analytics']['status'], r['pending']['status'], r['waiting']['status'], r['ok']), ('error', 'error', 'error', True))
        self.assertEqual(self.call(Session(), Client(), {'GA4_PROPERTY_ID': ''})['analytics']['status'], 'no_access')

    def test_wired_behind_the_login(self):
        import app as A
        self.assertEqual(A.app.test_client().get('/api/store-revenue').status_code, 401)
        self.assertIn('COPY store_revenue.py', (R / 'Dockerfile').read_text(encoding='utf-8'))


if __name__ == '__main__':
    unittest.main()
