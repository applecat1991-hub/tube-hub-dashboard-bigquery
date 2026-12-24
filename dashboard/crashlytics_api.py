"""Read-only Crashlytics source for the analytics dashboards (shared module).

Uses the public Firebase Crashlytics API (v1alpha). GET requests only: it never changes an issue.
Needs roles/firebasecrashlytics.viewer on the Cloud Run service account. No BigQuery cost.
Facts that shape this module (checked 2026-12-24 against live data):
  * The API keeps 90 days. Daily buckets are UTC days (07:00-07:00 ICT).
  * totalUsersCount for a FATAL-only filter on ONE DAY mixes in Google Analytics users, while longer
    intervals do not. So per-day user totals are read WITHOUT an error-type filter (Crashlytics SDK only).
  * With granularity=DAY the first metric is the whole interval, not a day.
  * Crashes that happen before the session starts are counted as events but not in crash-free rates.
"""
from __future__ import annotations

import datetime as dt
import logging
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from flask import jsonify, request

API = 'https://firebasecrashlytics.googleapis.com/v1alpha'
PERIODS = (7, 30, 90)
OVERVIEW_TTL = 15 * 60
ISSUE_TTL = 15 * 60
PING_TTL = 15 * 60
ISSUE_ID = re.compile(r'^[0-9a-f]{32}$')
STATES = ['OPEN', 'CLOSED', 'MUTED']


def _iso(t):
    return t.strftime('%Y-%m-%dT%H:%M:%SZ')


def _int(v):
    try:
        return int(v)
    except (TypeError, ValueError):
        return None


def _metrics(m):
    """Normalise one IntervalMetrics. Unknown stays None and is never turned into 0."""
    m = m or {}
    users, sessions = _int(m.get('totalUsersCount')), _int(m.get('totalSessionsCount'))
    return {
        'start': m.get('startTime'), 'end': m.get('endTime'),
        'events': _int(m.get('eventsCount')), 'impacted_users': _int(m.get('impactedUsersCount')),
        'impacted_sessions': _int(m.get('impactedSessionsCount')),
        'total_users': users, 'total_sessions': sessions,
        'crash_free_users': m.get('crashFreeUsersPercentage') if users else None,
        'crash_free_sessions': m.get('crashFreeSessionsPercentage') if sessions else None,
    }


def _first(report):
    groups = (report or {}).get('groups') or [{}]
    return _metrics((groups[0].get('metrics') or [None])[0])


def _days(report):
    groups = (report or {}).get('groups') or [{}]
    out = {}
    for m in groups[0].get('metrics') or []:
        s, e = str(m.get('startTime') or ''), str(m.get('endTime') or '')
        if len(s) < 10 or len(e) < 10:
            continue
        span = dt.date.fromisoformat(e[:10]) - dt.date.fromisoformat(s[:10])
        if s[11:19] == '00:00:00' and e[11:19] == '00:00:00' and span.days == 1:
            out[s[:10]] = _metrics(m)
    return out


def _issue(i):
    return {
        'id': i.get('id'), 'title': i.get('title'), 'subtitle': i.get('subtitle'),
        'type': i.get('errorType'), 'state': i.get('state'),
        'signals': [s.get('signal') for s in i.get('signals') or [] if s.get('signal')],
        'first_version': i.get('firstSeenVersion'), 'last_version': i.get('lastSeenVersion'),
        'first_seen': i.get('firstSeenTime'), 'last_seen': i.get('lastSeenTime'),
        'notes': _int(i.get('notesCount')), 'uri': i.get('uri'),
    }


def _named(report, key, limit):
    rows = []
    for g in (report or {}).get('groups') or []:
        # OS and device reports nest versions/models in subgroups; keep the most specific level.
        for x in g.get('subgroups') or [g]:
            n = x.get(key) or g.get(key) or {}
            m = _metrics((x.get('metrics') or [None])[0])
            if m['events'] or m['total_users']:
                name = n.get('displayName') or n.get('displayVersion') or '(không rõ)'
                rows.append({'name': name, 'marketing': n.get('marketingName'), **m})
    rows.sort(key=lambda r: (-(r['events'] or 0), -(r['total_users'] or 0)))
    return rows[:limit]


def _frames(frames, limit=14):
    return [{'symbol': f.get('symbol'), 'file': f.get('file'), 'line': f.get('line'),
             'library': f.get('library'), 'blamed': bool(f.get('blamed')),
             'own': f.get('owner') == 'DEVELOPER'} for f in (frames or [])[:limit]]


def _event(e):
    """Only what is needed to debug. Installation, session and user identifiers are dropped on purpose."""
    stacks = [{'title': x.get('title') or x.get('type'), 'message': x.get('exceptionMessage') or x.get('subtitle'),
               'frames': _frames(x.get('frames'))} for x in (e.get('exceptions') or [])[:3]]
    if not stacks:
        threads = e.get('threads') or []
        pick = [t for t in threads if t.get('crashed') or t.get('blamed')] or threads[:1]
        stacks = [{'title': t.get('title') or t.get('name'), 'message': t.get('subtitle'),
                   'frames': _frames(t.get('frames'))} for t in pick[:2]]
    mem, sto = e.get('memory') or {}, e.get('storage') or {}
    return {
        'time': e.get('eventTime'), 'device': (e.get('device') or {}).get('displayName'),
        'os': (e.get('operatingSystem') or {}).get('displayVersion'),
        'version': (e.get('version') or {}).get('displayName'), 'process': e.get('processState'),
        'orientation': e.get('deviceOrientation'),
        'memory_free': _int(mem.get('free')), 'storage_free': _int(sto.get('free')),
        'stacks': stacks,
        'breadcrumbs': [{'time': b.get('eventTime'), 'title': b.get('title'),
                         'screen': (b.get('params') or {}).get('firebase_screen_class')}
                        for b in (e.get('breadcrumbs') or [])[-12:]],
    }


class Crashlytics:
    def __init__(self, project_id, app_id, session=None):
        self.base = f'{API}/projects/{project_id}/apps/{app_id}'
        self.console = f'https://console.firebase.google.com/project/{project_id}/crashlytics'
        self._session = session
        self._lock = threading.Lock()
        self._cache = {}
        self._key_locks = {}

    def _http(self):
        if self._session is None:
            with self._lock:
                if self._session is None:
                    import google.auth
                    from google.auth.transport.requests import AuthorizedSession
                    creds, _ = google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platform'])
                    self._session = AuthorizedSession(creds)
        return self._session

    def get(self, path, **params):
        for attempt in range(3):
            r = self._http().get(f'{self.base}/{path}', params=params, timeout=25)
            if r.status_code in (429, 500, 502, 503, 504) and attempt < 2:
                time.sleep(0.6 * (attempt + 1))
                continue
            if r.status_code != 200:
                raise RuntimeError(f'Crashlytics API {r.status_code} for {path.split("/")[0]}: {r.text[:200]}')
            return r.json()

    def _report(self, name, start, end, types=None, **extra):
        p = {'filter.interval.startTime': _iso(start), 'filter.interval.endTime': _iso(end), 'pageSize': 100, **extra}
        if types:
            p['filter.issue.errorTypes'] = types
        return self.get(f'reports/{name}', **p)

    def cached(self, key, ttl, build, force=False):
        """One upstream refresh per key at a time. On failure the last good copy is served, marked stale."""
        with self._lock:
            lock = self._key_locks.setdefault(key, threading.Lock())
        with lock:
            hit, now = self._cache.get(key), time.monotonic()
            if hit and (now < hit['expires'] and not (force and now - hit['at'] > 60)):
                return {**hit['data'], 'fromCache': True}
            try:
                data = build()
            except Exception:
                logging.exception('Crashlytics read failed: %s', key[0])
                if hit:
                    return {**hit['data'], 'fromCache': True, 'stale': True,
                            'warning': 'Không tải được Crashlytics mới; đang hiển thị bản lưu gần nhất.'}
                raise
            if len(self._cache) > 200:
                self._cache.clear()
            self._cache[key] = {'data': data, 'at': now, 'expires': now + ttl}
            return {**data, 'fromCache': False}

    def overview(self, days):
        now = dt.datetime.now(dt.timezone.utc).replace(microsecond=0)
        start = now - dt.timedelta(days=days) + dt.timedelta(minutes=5 if days == 90 else 0)
        midnight = now.replace(hour=0, minute=0, second=0)
        first_day = midnight - dt.timedelta(days=min(days, 89) - 1)
        prev = start - dt.timedelta(days=days)
        day = {'granularity': 'TIME_GRANULARITY_DAY'}
        jobs = {
            'fatal': ('appSummary', start, now, 'FATAL', {}),
            'anr': ('appSummary', start, now, 'ANR', {}),
            'nonfatal': ('appSummary', start, now, 'NON_FATAL', {}),
            'd_fatal': ('appSummary', first_day, now, 'FATAL', day),
            'd_anr': ('appSummary', first_day, now, 'ANR', day),
            'd_all': ('appSummary', first_day, now, None, day),
            'issues': ('topIssues', start, now, None, {'filter.issue.states': STATES}),
            'versions': ('topVersions', start, now, 'FATAL', {}),
            'versions_anr': ('topVersions', start, now, 'ANR', {}),
            'release': ('releaseVersions', start, now, 'FATAL', {}),
            'os': ('topOperatingSystems', start, now, ['FATAL', 'ANR'], {}),
            'devices': ('topAndroidDevices', start, now, ['FATAL', 'ANR'], {}),
        }
        if days * 2 <= 60:
            jobs['p_fatal'] = ('appSummary', prev, start, 'FATAL', {})
            jobs['p_anr'] = ('appSummary', prev, start, 'ANR', {})
        with ThreadPoolExecutor(8) as ex:
            fut = {k: ex.submit(self._report, n, a, b, t, **x) for k, (n, a, b, t, x) in jobs.items()}
            r = {k: f.result() for k, f in fut.items()}
        fatal, anr, allt = _days(r['d_fatal']), _days(r['d_anr']), _days(r['d_all'])
        daily, d = [], first_day.date()
        while d <= now.date():
            k = d.isoformat()
            f, a, t = fatal.get(k) or {}, anr.get(k) or {}, allt.get(k) or {}
            daily.append({'date': k, 'crash': f.get('events'), 'anr': a.get('events'),
                          'crash_users': f.get('impacted_users'),
                          'crash_free_sessions': f.get('crash_free_sessions'),
                          'sessions': t.get('total_sessions'), 'measured_users': t.get('total_users'),
                          'partial': d == now.date()})
            d += dt.timedelta(days=1)
        released = {(g.get('version') or {}).get('displayName') for g in r['release'].get('groups') or []}
        anr_by = {v['name']: v['events'] for v in _named(r['versions_anr'], 'version', 100)}
        # topVersions lists only versions that had events, so healthy releases come from releaseVersions.
        by_name = {v['name']: v for v in _named(r['release'], 'version', 100) + _named(r['versions'], 'version', 100)}
        versions = [{**v, 'anr': anr_by.get(v['name'], 0), 'released': v['name'] in released} for v in by_name.values()]
        versions.sort(key=lambda v: (-(v['total_users'] or 0), -(v['events'] or 0)))
        issues = []
        for g in r['issues'].get('groups') or []:
            m = _metrics((g.get('metrics') or [None])[0])
            issues.append({**_issue(g.get('issue') or {}), 'events': m['events'],
                           'users': m['impacted_users'], 'sessions': m['impacted_sessions']})
        return {
            'days': days, 'from': _iso(start), 'to': _iso(now), 'console': self.console,
            'fatal': _first(r['fatal']), 'anr': _first(r['anr']), 'nonfatal': _first(r['nonfatal']),
            'previous': {'fatal': _first(r['p_fatal']), 'anr': _first(r['p_anr'])} if 'p_fatal' in r else None,
            'daily': daily, 'issues': issues, 'issues_truncated': bool(r['issues'].get('nextPageToken')),
            'versions': versions[:20], 'os': _named(r['os'], 'operatingSystem', 12),
            'devices': _named(r['devices'], 'device', 12), 'refreshedAtUtc': _iso(now),
        }

    def issue(self, issue_id, days):
        now = dt.datetime.now(dt.timezone.utc).replace(microsecond=0)
        start = now - dt.timedelta(days=days) + dt.timedelta(minutes=5 if days == 90 else 0)
        only = {'filter.issue.id': issue_id}
        with ThreadPoolExecutor(5) as ex:
            v = ex.submit(self._report, 'topVersions', start, now, None, **only)
            o = ex.submit(self._report, 'topOperatingSystems', start, now, None, **only)
            d = ex.submit(self._report, 'topAndroidDevices', start, now, None, **only)
            # Without an interval the API only looks at the last 7 days.
            e = ex.submit(self.get, 'events', pageSize=3, **{'filter.interval.startTime': _iso(start),
                                                             'filter.interval.endTime': _iso(now)}, **only)
            i = ex.submit(self.get, f'issues/{issue_id}')
            pick = lambda rows: [x for x in rows if x['events']][:8]
            return {'issue': _issue(i.result()), 'days': days,
                    'versions': pick(_named(v.result(), 'version', 100)),
                    'os': pick(_named(o.result(), 'operatingSystem', 100)),
                    'devices': pick(_named(d.result(), 'device', 100)),
                    'events': [_event(x) for x in e.result().get('events') or []],
                    'refreshedAtUtc': _iso(now)}

    def ping(self):
        now = dt.datetime.now(dt.timezone.utc)
        self._report('appSummary', now - dt.timedelta(days=1), now)
        return {'ok': True}


def register(app, require_auth, error, project_id, app_id):
    src = Crashlytics(project_id, app_id)

    def period():
        try:
            d = int(request.args.get('days', '30'))
        except ValueError:
            return None
        return d if d in PERIODS else None

    @app.get('/api/crash/overview')
    @require_auth
    def crash_overview():
        d = period()
        if d is None:
            return error('Khoảng thời gian không hợp lệ.', 400)
        try:
            data = src.cached(('overview', d), OVERVIEW_TTL, lambda: src.overview(d), request.args.get('force') == '1')
        except Exception:
            return error('Không đọc được Crashlytics. Kiểm tra quyền của service account và Cloud Run logs.', 503)
        flags = {k: data.pop(k) for k in ('fromCache', 'stale', 'warning') if k in data}
        return jsonify({'ok': True, 'dataset': 'crash', 'rows': [data], 'source': 'Firebase Crashlytics API',
                        'refreshedAtUtc': data['refreshedAtUtc'], **flags})

    @app.get('/api/crash/issue/<issue_id>')
    @require_auth
    def crash_issue(issue_id):
        d = period()
        if d is None or not ISSUE_ID.match(issue_id):
            return error('Mã lỗi hoặc khoảng thời gian không hợp lệ.', 400)
        try:
            data = src.cached(('issue', issue_id, d), ISSUE_TTL, lambda: src.issue(issue_id, d))
        except Exception:
            return error('Không đọc được chi tiết lỗi này từ Crashlytics.', 503)
        return jsonify({'ok': True, **data})

    @app.get('/api/crash/ping')
    def crash_ping():
        """Public yes/no: can this service read Crashlytics? No metrics. Cached, so it cannot be used to spam the API."""
        try:
            ok = bool(src.cached(('ping',), PING_TTL, src.ping).get('ok'))
        except Exception:
            src._cache[('ping',)] = {'data': {'ok': False}, 'at': time.monotonic(), 'expires': time.monotonic() + 60}
            ok = False
        return jsonify({'ok': ok}), (200 if ok else 503)

    return src
