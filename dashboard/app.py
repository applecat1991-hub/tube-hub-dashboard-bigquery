"""Tube Hub - Video Downloader: protected, read-only BigQuery dashboard.

Cloud Run service is publicly callable ONLY to serve the login page. Every
BigQuery-backed endpoint enforces a verified Firebase ID token and allowlist.
No database writes, model calls, training, or scheduled jobs.
"""
from __future__ import annotations

import datetime as dt
import decimal
import hashlib
import json
import logging
import os
import pathlib
import threading
import time
from functools import wraps

from flask import Flask, jsonify, request, send_from_directory

import crashlytics_api
import hub_login
import store_revenue

PROJECT_ID = os.environ.get('GCP_PROJECT', 'tube-hub-video-downloader')
REGION = os.environ.get('BQ_LOCATION', 'asia-southeast1')
CACHE_SECONDS = max(300, int(os.environ.get('CACHE_SECONDS', '3600')))
MAX_BYTES_BILLED = max(1, int(os.environ.get('MAX_BYTES_BILLED', str(20 * 1024 ** 3))))
ALLOWED_EMAILS = frozenset(x.strip().lower() for x in
                           os.environ.get('ALLOWED_EMAILS', '').split(',') if x.strip())
FIREBASE_WEB_API_KEY = os.environ.get('FIREBASE_WEB_API_KEY', '')
FIREBASE_AUTH_DOMAIN = os.environ.get('FIREBASE_AUTH_DOMAIN', f'{PROJECT_ID}.firebaseapp.com')

# P3: do not re-run expensive 35-day GA4 scan when finalized day is unchanged.
# The cheap metadata guard must pass a separate BigQuery DRY RUN before deploy.
DAILY_FULL_REFRESH_SECONDS = max(CACHE_SECONDS, int(os.environ.get('DAILY_FULL_REFRESH_SECONDS', '86400')))
DAILY_WATERMARK_MAX_BYTES = 128 * 1024 ** 2
# P3 hotfix: read the *materialized* audit written by the existing Daily Refresh.
# The old v_data_watermark view expands into a ~10 GiB scan; NEVER use it
# for an hourly freshness check. A failed/missing audit must not count as fresh.
DAILY_WATERMARK_SQL = (
    'SELECT finalized_through_date AS data_through, '
    'status AS audit_status, audited_at AS audit_at '
    'FROM `tube-hub-video-downloader.vm_analytics.data_quality_audit` '
    'ORDER BY audited_at DESC, finalized_through_date DESC LIMIT 1'
)

BASE = pathlib.Path(__file__).resolve().parent
DATASETS = {
    'daily': '01_daily_overview.sql',
    'retention': '02_retention_cohorts.sql',
    'funnel': '03_first_3_days_funnel.sql',
    'ml': '04_ml_readiness.sql',
    'health': '05_pipeline_health.sql',
    'insights': '06_insights_actions.sql',
}
SQL = {name: (BASE / 'sql' / filename).read_text(encoding='utf-8')
       for name, filename in DATASETS.items()}
# Historical 2x7D R2 result is an authenticated, read-only snapshot.
# Do not expose these aggregate metrics in the publicly served login HTML.
R2_LIFECYCLE_REPORT = json.loads(
    (BASE / 'reports' / 'r2_lifecycle_2x7d_snapshot.json').read_text(encoding='utf-8')
)
assert R2_LIFECYCLE_REPORT['status'] == 'HISTORICAL_OBSERVATION_ONLY'
assert R2_LIFECYCLE_REPORT['refresh_status'] == 'STATIC_SNAPSHOT_NOT_AUTO_REFRESHED'
# R3 historical offline evidence: authenticated snapshot only; no BigQuery query, no model calls.
R3_EVIDENCE_REPORT = json.loads(
    (BASE / 'reports' / 'r3_ml_offline_evidence_20261120.json').read_text(encoding='utf-8')
)
assert R3_EVIDENCE_REPORT['status'] == 'HISTORICAL_OFFLINE_EVIDENCE_ONLY'
assert R3_EVIDENCE_REPORT['refresh_status'] == 'STATIC_SNAPSHOT_NOT_AUTO_REFRESHED'
# TAKEOVER 2026-11-25: materialized BI layer (vm_analytics.bi_*), refreshed daily by
# sp_bi_refresh_v1 inside the "Tube Hub Analytics Daily Refresh" scheduled query. Tiny tables only.
BI_NAMES = ('kpi', 'quality', 'ads', 'iap', 'segments', 'drivers', 'adsstrat',
            'anomalies', 'insights', 'ml', 'cost', 'status', 'revenue', 'revrecon',
            'freshness', 'periods', 'explain', 'retseg', 'stability', 'dq', 'mleval', 'mlreg', 'findings', 'mlhist',
            'paywall', 'buytiming')
BI_SQL = {n: (BASE / 'sql' / 'bi' / f'{n}.sql').read_text(encoding='utf-8') for n in BI_NAMES}
BI_MAX_BYTES = 256 * 1024 ** 2
_bi_cache: dict[str, dict] = {}
_bi_lock = threading.Lock()
HEALTH_CACHE_SECONDS = max(60, int(os.environ.get('HEALTH_CACHE_SECONDS', '300')))
_health_cache: dict = {}
_health_lock = threading.Lock()
WEEKLY_SQL = (BASE / 'sql' / '08_weekly_learning_materialized.sql').read_text(encoding='utf-8')
WEEKLY_MAX_BYTES = 128 * 1024 ** 2
WEEKLY_CACHE_SECONDS = 12 * 3600
_weekly_cache = {}
_weekly_lock = threading.Lock()
app = Flask(__name__, static_folder=None)
app.json.ensure_ascii = False

# Single worker Cloud Run instance: in-memory TTL avoids unnecessary query jobs.
# Additional instances still query separately. No disk or cross-user cache.
_cache: dict[str, dict] = {}
_locks = {name: threading.Lock() for name in SQL}
_client = None
_client_lock = threading.Lock()
_firebase_init_lock = threading.Lock()


def _bq_client():
    global _client
    if _client is None:
        with _client_lock:
            if _client is None:
                from google.cloud import bigquery
                _client = bigquery.Client(project=PROJECT_ID, location=REGION)
    return _client


def _encode(v):
    if isinstance(v, (dt.date, dt.datetime, dt.time)):
        return v.isoformat()
    if isinstance(v, decimal.Decimal):
        return float(v)
    if isinstance(v, bytes):
        return v.hex()
    return v


def _error(message: str, code: int):
    r = jsonify({'error': message, 'ok': False})
    r.status_code = code
    r.headers['Cache-Control'] = 'private, no-store'
    return r


def require_firebase_auth(fn):
    @wraps(fn)
    def wrapped(*args, **kwargs):
        # Fail closed if the allowlist or Firebase project has not been set.
        if not ALLOWED_EMAILS or not FIREBASE_WEB_API_KEY:
            return _error('Chưa cấu hình đăng nhập Google hoặc danh sách email được phép.', 503)
        token = request.headers.get('Authorization', '')
        if not token.startswith('Bearer '):
            return _error('Vui lòng đăng nhập Google.', 401)
        try:
            import firebase_admin
            with _firebase_init_lock:
                try:
                    firebase_admin.get_app()
                except ValueError:
                    firebase_admin.initialize_app(options={'projectId': PROJECT_ID})
            decoded = hub_login.verify(token[7:], PROJECT_ID)
            email = str(decoded.get('email') or '').strip().lower()
            if not decoded.get('email_verified') or email not in ALLOWED_EMAILS:
                return _error('Tài khoản chưa được cấp quyền xem báo cáo.', 403)
        except Exception:
            # Never log secrets or bearer token.
            return _error('Phiên đăng nhập không hợp lệ hoặc đã hết hạn.', 401)
        return fn(*args, **kwargs)
    return wrapped


@app.after_request
def secure_headers(resp):
    resp.headers['X-Content-Type-Options'] = 'nosniff'
    resp.headers['Referrer-Policy'] = 'strict-origin-when-cross-origin'
    resp.headers['X-Frame-Options'] = 'DENY'
    if request.path.startswith('/api/'):
        resp.headers['Cache-Control'] = 'private, no-store'
        resp.headers['Vary'] = 'Authorization'
    return resp


@app.get('/')
def dashboard():
    return send_from_directory(BASE / 'public', 'index.html')


@app.get('/crashlytics.js')
def crashlytics_script():
    return send_from_directory(BASE / 'public', 'crashlytics.js')


@app.get('/revenue_charts.js')
def revenue_charts_script():
    return send_from_directory(BASE / 'public', 'revenue_charts.js')


@app.get('/api/public-config')
def public_config():
    # Firebase Web API key is a browser config identifier, NOT a private key.
    return jsonify({
        'projectId': PROJECT_ID,
        'apiKey': FIREBASE_WEB_API_KEY,
        'authDomain': FIREBASE_AUTH_DOMAIN,
        'configured': bool(FIREBASE_WEB_API_KEY and ALLOWED_EMAILS),
        'cacheSeconds': CACHE_SECONDS,
    })


@app.get('/api/reports/lifecycle')
@require_firebase_auth
def read_lifecycle_report():
    # No BigQuery query, no model scoring, no GA4 reads.
    # The response is still restricted to allowed, verified Firebase accounts.
    return jsonify({
        'ok': True, 'dataset': 'lifecycle', 'rows': [R2_LIFECYCLE_REPORT],
        'source': 'Verified historical R2 2x7D snapshot',
        'fromCache': True, 'staticSnapshot': True,
    })


@app.get('/api/reports/ml-evidence')
@require_firebase_auth
def read_r3_ml_evidence():
    # Historical evidence only, never execute ML scoring or BigQuery queries.
    return jsonify({
        'ok': True, 'dataset': 'r3evidence', 'rows': [R3_EVIDENCE_REPORT],
        'source': 'Reviewed R3 historical evaluation and shadow-readiness evidence',
        'staticSnapshot': True, 'fromCache': True,
    })


@app.get('/api/reports/weekly')
@require_firebase_auth
def read_weekly_report():
    # On-demand only on the Insights tab. Single materialized-source query.
    # No schedule, raw GA4 events, ML predictions or config writes.
    with _weekly_lock:
        now = time.monotonic()
        if _weekly_cache.get('payload') and now < _weekly_cache.get('expires', 0):
            return jsonify({**_weekly_cache['payload'], 'fromCache': True})
        try:
            from google.cloud import bigquery
            job = _bq_client().query(
                WEEKLY_SQL, location=REGION,
                job_config=bigquery.QueryJobConfig(
                    use_legacy_sql=False, use_query_cache=True,
                    maximum_bytes_billed=WEEKLY_MAX_BYTES,
                ),
            )
            rows = [{k: _encode(v) for k, v in r.items()}
                    for r in job.result(timeout=90)]
            categories = {(str(r.get('category')), str(r.get('metric'))) for r in rows}
            expected = {('KPI', k) for k in ('DAU','NEW_USERS','DOWNLOAD_SUCCESS','EXTRACT_SUCCESS')}
            expected |= {('RETENTION', h) for h in ('D1','D3','D7')}
            if len(rows) != 7 or categories != expected:
                raise ValueError('Weekly report schema/coverage mismatch; no publication')
            payload = {
                'ok': True, 'dataset': 'weekly', 'rows': rows,
                'source': 'BigQuery materialized aggregates ONLY',
                'contract': 'R2_WEEKLY_LEARNING_V1',
                'refreshedAtUtc': dt.datetime.now(dt.timezone.utc).isoformat(),
                'sqlSha256': hashlib.sha256(WEEKLY_SQL.encode()).hexdigest()[:16],
                'maxBytesBilled': WEEKLY_MAX_BYTES,
            }
            _weekly_cache.update(payload=payload, expires=now + WEEKLY_CACHE_SECONDS)
            return jsonify({**payload, 'fromCache': False})
        except Exception:
            logging.exception('R2 weekly materialized query failed')
            # Never relabel an expired/provisional result as current.
            return _error('Báo cáo tuần chưa sẵn sàng (nguồn hoặc giới hạn chi phí).', 503)


@app.get('/api/bi/<name>')
@require_firebase_auth
def read_bi(name):
    if name not in BI_SQL:
        return _error('Nguồn dữ liệu không tồn tại.', 404)
    with _bi_lock:
        now = time.monotonic()
        hit = _bi_cache.get(name)
        if hit and now < hit['expires']:
            return jsonify({**hit['payload'], 'fromCache': True})
    try:
        from google.cloud import bigquery
        job = _bq_client().query(
            BI_SQL[name], location=REGION,
            job_config=bigquery.QueryJobConfig(use_legacy_sql=False, use_query_cache=True,
                                               maximum_bytes_billed=BI_MAX_BYTES))
        rows = [{k: _encode(v) for k, v in r.items()} for r in job.result(timeout=90)]
        if len(rows) > 50000:
            raise ValueError('BI rows exceed dashboard limit')
        payload = {'ok': True, 'dataset': 'bi_' + name, 'rows': rows, 'source': 'BigQuery BI materialized',
                   'refreshedAtUtc': dt.datetime.now(dt.timezone.utc).isoformat(),
                   'sqlSha256': hashlib.sha256(BI_SQL[name].encode()).hexdigest()[:16]}
        with _bi_lock:
            _bi_cache[name] = {'payload': payload, 'expires': time.monotonic() + CACHE_SECONDS}
        return jsonify({**payload, 'fromCache': False})
    except Exception:
        logging.exception('BI read failed: %s', name)
        with _bi_lock:
            hit = _bi_cache.get(name)
        if hit:
            return jsonify({**hit['payload'], 'fromCache': True, 'stale': True,
                            'warning': 'Không tải được dữ liệu mới; đang hiển thị bản cache cũ.'})
        return _error('Không đọc được bảng BI.', 503)


@app.get('/api/health')
def api_health():
    """Public liveness + data freshness (no business metrics). Cloud Run reserves paths ending in 'z'."""
    now = time.monotonic()
    with _health_lock:
        if _health_cache and now < float(_health_cache.get('expires', 0)):
            resp = jsonify(_health_cache['body'])
            resp.status_code = int(_health_cache['status'])
            return resp
    try:
        from google.cloud import bigquery
        job = _bq_client().query(
            BI_SQL['status'], location=REGION,
            job_config=bigquery.QueryJobConfig(use_legacy_sql=False, use_query_cache=True,
                                               maximum_bytes_billed=BI_MAX_BYTES))
        rows = list(job.result(timeout=30))
        if not rows:
            body = {'ok': False, 'service': 'tubehub-analytics-readonly', 'status': 'AWAITING_GA4_EXPORT'}
            resp = jsonify(body)
            resp.status_code = 503
            return resp
        r = rows[0]
        fresh = r.ga4_lag_days is not None and r.ga4_lag_days <= 3 and r.bi_age_hours is not None and r.bi_age_hours <= 36 \
            and r.dq_status == 'PASS'
        body = {'ok': bool(fresh), 'service': 'tubehub-analytics-readonly', 'ga4LagDays': r.ga4_lag_days,
                'biAgeHours': r.bi_age_hours, 'dataQuality': r.dq_status}
        status_code = 200 if fresh else 503
        with _health_lock:
            _health_cache['body'] = body
            _health_cache['status'] = status_code
            _health_cache['expires'] = time.monotonic() + HEALTH_CACHE_SECONDS
        resp = jsonify(body)
        resp.status_code = status_code
        return resp
    except Exception:
        logging.exception('health check failed')
        return _error('health check failed', 503)


@app.get('/healthz')
def healthz():
    return jsonify({'ok': True, 'service': 'tubehub-analytics-readonly'})


def _recheck_daily_watermark():
    """Cheap source watermark check; unlike the full Daily query, no raw events."""
    from google.cloud import bigquery
    job = _bq_client().query(
        DAILY_WATERMARK_SQL,
        location=REGION,
        job_config=bigquery.QueryJobConfig(
            use_legacy_sql=False,
            use_query_cache=True,
            maximum_bytes_billed=DAILY_WATERMARK_MAX_BYTES,
        ),
    )
    rows = list(job.result(timeout=45))
    if len(rows) != 1 or rows[0].data_through is None:
        raise ValueError('Daily audit has no valid finalized date')
    if rows[0].audit_status != 'PASS':
        raise ValueError('Daily audit is not PASS; refuse to mark cached data fresh')
    return str(rows[0].data_through)


def _same_daily_watermark(previous, now):
    """Only reuse existing Daily response when source date matches and age <24h."""
    if not previous or now - previous.get('full_refresh_at', -float('inf')) >= DAILY_FULL_REFRESH_SECONDS:
        return False
    rows = previous['payload'].get('rows') or []
    if not rows or not rows[0].get('data_through'):
        return False
    return str(rows[0]['data_through']) == _recheck_daily_watermark()


@app.get('/api/data/<dataset>')
@require_firebase_auth
def read_dataset(dataset):
    if dataset not in SQL:
        return _error('Nguồn dữ liệu không tồn tại.', 404)

    with _locks[dataset]:
        now = time.monotonic()
        previous = _cache.get(dataset)
        if previous and now < previous['expires']:
            return jsonify({**previous['payload'], 'fromCache': True})
        # Daily is special: expensive source may use wildcard GA4 tables,
        # where native BigQuery result cache is not available. Do not scan
        # those tables hourly merely because the in-memory TTL expired.
        if dataset == 'daily' and previous:
            try:
                if _same_daily_watermark(previous, now):
                    previous['expires'] = now + CACHE_SECONDS
                    previous['last_watermark_check_at'] = dt.datetime.now(dt.timezone.utc).isoformat()
                    return jsonify({**previous['payload'], 'fromCache': True,
                                    'watermarkRevalidated': True,
                                    'watermarkCheckedAtUtc': previous['last_watermark_check_at']})
            except Exception:
                logging.exception('Daily watermark guard failed; do not present stale as fresh')
                return jsonify({**previous['payload'], 'fromCache': True,
                                'stale': True,
                                'warning': 'Không xác minh được ngày chốt mới; đang hiển thị cache cũ.'})
        try:
            from google.cloud import bigquery
            job = _bq_client().query(
                SQL[dataset],
                location=REGION,
                job_config=bigquery.QueryJobConfig(
                    use_legacy_sql=False,
                    use_query_cache=True,
                    maximum_bytes_billed=MAX_BYTES_BILLED,
                ),
            )
            rows = [{k: _encode(v) for k, v in r.items()}
                    for r in job.result(timeout=180)]
            # Limit accidental growth and browser payload, not source table updates.
            if len(rows) > 10000:
                raise ValueError('Số dòng nguồn vượt giới hạn dashboard 10.000.')
            generated = dt.datetime.now(dt.timezone.utc).isoformat()
            payload = {
                'ok': True, 'dataset': dataset, 'rows': rows,
                'refreshedAtUtc': generated, 'source': 'BigQuery live',
                'sqlFile': DATASETS[dataset],
                'sqlSha256': hashlib.sha256(SQL[dataset].encode('utf-8')).hexdigest()[:16],
                'decisionSnapshot': '2026-10-26' if dataset == 'ml' else None,
            }
            _cache[dataset] = {'payload': payload, 'expires': now + CACHE_SECONDS,
                               'full_refresh_at': now}
            return jsonify({**payload, 'fromCache': False})
        except Exception:
            logging.exception('R4 BigQuery read failed, dataset=%s', dataset)
            # Preserve previously successful data but label it STALE explicitly.
            if previous:
                return jsonify({**previous['payload'], 'fromCache': True,
                                'stale': True,
                                'warning': 'Không tải được dữ liệu mới; đang hiển thị bản cache cũ.'})
            return _error('Không đọc được BigQuery. Kiểm tra quyền service account, region và Cloud Run logs.', 503)


# Crashlytics tab: read-only Firebase Crashlytics API, separate from BigQuery. Shared module.
crashlytics_api.register(app, require_firebase_auth, _error, PROJECT_ID,
                         os.environ.get('CRASHLYTICS_APP_ID', '1:16139232573:android:5966836b04b995b7a11154'))


# Lets the shared sign-in page ask whether an account may open this dashboard.
hub_login.register(app, require_firebase_auth)


# Revenue charts: renewals and refunds from Google Analytics, unpaid purchases from BigQuery. Shared module.
store_revenue.register(app, require_firebase_auth, _bq_client, PROJECT_ID, REGION)


if __name__ == '__main__':
    app.run(host='0.0.0.0', port=int(os.environ.get('PORT', '8080')))
