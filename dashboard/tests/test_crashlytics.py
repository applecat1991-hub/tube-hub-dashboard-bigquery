"""Crashlytics tab: offline tests with a fake API (no network, no credentials)."""
from pathlib import Path
import datetime as dt, sys, unittest
R = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(R))
HTML = (R / 'public/index.html').read_text(encoding='utf-8')
APP = (R / 'app.py').read_text(encoding='utf-8')
SRC = (R / 'crashlytics_api.py').read_text(encoding='utf-8')
JS = (R / 'public/crashlytics.js').read_text(encoding='utf-8')
try:
    import crashlytics_api as C
    from flask import Flask, jsonify
except ImportError:
    C = None
ISSUE = 'a' * 32


class FakeResponse:
    status_code, text = 200, ''
    def __init__(self, body): self.body = body
    def json(self): return self.body


class FakeSession:
    """Only .get exists, so any write attempt fails the test."""
    def __init__(self): self.calls, self.down = [], False
    def get(self, url, params=None, timeout=None):
        self.calls.append((url, params))
        if self.down:
            r = FakeResponse({}); r.status_code = 403; return r
        today = dt.datetime.now(dt.timezone.utc).strftime('%Y-%m-%dT00:00:00Z')
        yest = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=1)).strftime('%Y-%m-%dT00:00:00Z')
        whole = {'startTime': '2026-01-01T00:00:00Z', 'endTime': '2026-02-01T00:00:00Z', 'eventsCount': '999',
                 'impactedUsersCount': '9', 'totalUsersCount': '100', 'totalSessionsCount': '200',
                 'crashFreeUsersPercentage': 91.0, 'crashFreeSessionsPercentage': 95.5}
        if 'appSummary' in url:
            ms = [whole]
            if params.get('granularity'):
                users = '7000' if params.get('filter.issue.errorTypes') == 'FATAL' else '70'
                ms.append({'startTime': yest, 'endTime': today, 'eventsCount': '3', 'totalUsersCount': users,
                           'totalSessionsCount': '80', 'crashFreeSessionsPercentage': 97.0})
            return FakeResponse({'groups': [{'metrics': ms}]})
        if 'topIssues' in url:
            return FakeResponse({'groups': [{'issue': {'id': ISSUE, 'title': 'T', 'errorType': 'FATAL', 'state': 'OPEN'},
                                             'metrics': [{'eventsCount': '3', 'impactedUsersCount': '2'}]}]})
        if 'releaseVersions' in url:
            return FakeResponse({'groups': [{'version': {'displayName': '1.0 (1)'}, 'metrics': [{'eventsCount': '0', 'totalUsersCount': '50'}]}]})
        if '/events' in url:
            return FakeResponse({'events': [{'eventTime': 't', 'installationUuid': 'SECRET-UUID', 'crashlyticsSessionId': 'SECRET-SID',
                                             'user': {'id': 'SECRET-USER'}, 'threads': [{'name': 'x'}, {'name': 'main', 'blamed': True, 'frames': [{'symbol': 's'}]}]}]})
        if '/issues/' in url:
            return FakeResponse({'id': ISSUE, 'title': 'T'})
        return FakeResponse({})


@unittest.skipIf(C is None, 'flask is not installed')
class Backend(unittest.TestCase):
    def setUp(self):
        self.s = FakeSession(); self.c = C.Crashlytics('p', 'app', session=self.s)

    def test_daily_ignores_whole_interval_and_keeps_unknown_empty(self):
        d = self.c.overview(7)['daily']
        self.assertEqual(len(d), 7)
        self.assertEqual(d[-2]['crash'], 3)
        self.assertNotIn(999, [x['crash'] for x in d])
        self.assertIsNone(d[-1]['crash'])            # no data is None, never 0
        self.assertTrue(d[-1]['partial'])

    def test_daily_users_come_from_sdk_only_totals(self):
        self.assertEqual(self.c.overview(7)['daily'][-2]['measured_users'], 70)

    def test_healthy_release_without_crash_is_listed(self):
        self.assertEqual([v['name'] for v in self.c.overview(7)['versions']], ['1.0 (1)'])

    def test_previous_period_only_when_the_api_still_has_it(self):
        self.assertIsNotNone(self.c.overview(30)['previous'])
        self.assertIsNone(self.c.overview(90)['previous'])

    def test_issue_drops_identifiers_and_picks_blamed_thread(self):
        r = self.c.issue(ISSUE, 90)
        self.assertNotIn('SECRET', str(r))
        self.assertEqual(r['events'][0]['stacks'][0]['title'], 'main')
        ev = [p for u, p in self.s.calls if u.endswith('/events')][0]
        self.assertIn('filter.interval.startTime', ev)   # otherwise only 7 days are searched

    def test_cache_and_stale_fallback(self):
        a = self.c.cached(('k',), 900, lambda: self.c.overview(7)); n = len(self.s.calls)
        b = self.c.cached(('k',), 900, lambda: self.c.overview(7))
        self.assertEqual((a['fromCache'], b['fromCache'], len(self.s.calls)), (False, True, n))
        self.c._cache[('k',)]['expires'] = 0; self.s.down = True
        with self.assertLogs(level='ERROR'):
            self.assertTrue(self.c.cached(('k',), 900, lambda: self.c.overview(7))['stale'])

    def test_routes_need_login_and_validate_input(self):
        from functools import wraps
        def deny(fn):
            @wraps(fn)
            def w(*a, **k): return jsonify({'ok': False}), 401
            return w
        err = lambda m, c: (jsonify({'ok': False, 'error': m}), c)
        for auth, want in ((deny, 401), (lambda f: f, 400)):
            app = Flask('x'); C.register(app, auth, err, 'p', 'app'); t = app.test_client()
            for u in ('/api/crash/overview?days=8', '/api/crash/issue/zz?days=30'):
                self.assertEqual(t.get(u).status_code, want, u)


class Wiring(unittest.TestCase):
    def test_tab_and_routes(self):
        for x in ('data-tab="crashlytics"', 'id="crashlytics"', "crashlytics:['crash','bi_kpi']", 'src="/crashlytics.js"'):
            self.assertEqual(HTML.count(x), 1, x)
        self.assertIn('crashlytics_api.register(app, require_firebase_auth', APP)
        self.assertIn('COPY crashlytics_api.py', (R / 'Dockerfile').read_text())

    def test_read_only(self):
        for bad in ('.post(', '.patch(', '.delete(', '.put(', 'batchUpdate'):
            self.assertNotIn(bad, SRC)
        self.assertNotIn('installationUuid', JS)


if __name__ == '__main__':
    unittest.main()
