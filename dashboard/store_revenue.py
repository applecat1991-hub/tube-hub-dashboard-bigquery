"""Store events that Google never exports to BigQuery (renewals, refunds, cancellations). Shared module.

Read-only and live, from the Google Analytics Data API: the same source as the Firebase revenue screen. Free.
Needs Viewer on this app's own GA4 property for the Cloud Run service account. Without it the answer is
status "no_access" and the page shows new purchases only, with a note, and offers the viewer to read GA4 with their
own Google account (revenue_charts.js does that in the browser; the viewer's access token never reaches this server). Nothing has to be deployed once access is given.
Also returns what sp_iap_pending_v1 found each night: unpaid purchases that GA4 counted as revenue, and every order still waiting for payment.

Environment: GA4_PROPERTY_ID; ADS_FROM_ADMOB=1 only when the app itself does not send its ad revenue any more.
"""
from __future__ import annotations

import datetime as dt
import logging
import os
import threading
import time
from zoneinfo import ZoneInfo

from flask import jsonify

API = 'https://analyticsdata.googleapis.com/v1beta/properties/{}:runReport'
SCOPE = 'https://www.googleapis.com/auth/analytics.readonly'
VN = ZoneInfo('Asia/Ho_Chi_Minh')
OK_SECONDS, RETRY_SECONDS = 3600, 600
LIMIT = 100000
STORE = {'app_store_subscription_renew': 'renew', 'app_store_subscription_convert': 'renew',
         'app_store_refund': 'refund', 'app_store_subscription_cancel': 'cancel'}


class NoAccess(Exception):
    pass


def _report(session, prop, dimensions, metrics, condition):
    r = session.post(API.format(prop), timeout=45, json={
        'dateRanges': [{'startDate': '365daysAgo', 'endDate': 'today'}], 'currencyCode': 'USD', 'limit': LIMIT,
        'dimensions': [{'name': d} for d in dimensions], 'metrics': [{'name': m} for m in metrics], 'dimensionFilter': condition})
    if r.status_code == 403:
        raise NoAccess()
    r.raise_for_status()
    body = r.json()
    if int(body.get('rowCount', 0)) > LIMIT:
        raise ValueError('more rows than one answer can hold')
    meta = body.get('metadata', {})
    if meta.get('currencyCode', 'USD') != 'USD':
        raise ValueError('answer is not in USD')
    zone = ZoneInfo(meta.get('timeZone', 'UTC'))
    partial = bool(meta.get('dataLossFromOtherRow') or meta.get('subjectToThresholding'))
    rows = [([v['value'] for v in x['dimensionValues']], [float(v['value']) for v in x['metricValues']]) for x in body.get('rows', [])]
    return rows, zone, partial


def _vn_day(date_hour, zone):
    """GA4 splits days by the property's own time zone; the dashboard uses Vietnam days."""
    return dt.datetime.strptime(date_hour, '%Y%m%d%H').replace(tzinfo=zone).astimezone(VN).date().isoformat()


def analytics(session, prop, ads):
    names = {'filter': {'fieldName': 'eventName', 'inListFilter': {'values': list(STORE)}}}
    rows, zone, partial = _report(session, prop, ['dateHour', 'eventName'], ['eventCount', 'grossPurchaseRevenue', 'refundAmount'], names)
    days = {}

    def day(date_hour):
        return days.setdefault(_vn_day(date_hour, zone), {'renew_usd': 0.0, 'renew_n': 0, 'refund_usd': 0.0, 'refund_n': 0, 'cancel_n': 0})
    for (hour, event), (count, gross, refund) in rows:
        d, kind = day(hour), STORE[event]
        d[kind + '_n'] += int(count)
        if kind == 'renew':
            d['renew_usd'] += gross
        elif kind == 'refund':
            d['refund_usd'] += abs(refund)
    if ads:
        # AdMob reports each impression to GA4 by itself. Older app versions also sent their own copy (source "max"): leave it out.
        only = {'andGroup': {'expressions': [
            {'filter': {'fieldName': 'eventName', 'stringFilter': {'value': 'ad_impression'}}},
            {'notExpression': {'filter': {'fieldName': 'adSourceName', 'stringFilter': {'value': 'max'}}}}]}}
        rows, zone, lost = _report(session, prop, ['dateHour'], ['totalAdRevenue'], only)
        partial = partial or lost
        for (hour,), (usd,) in rows:
            d = day(hour)
            d['admob_usd'] = d.get('admob_usd', 0.0) + usd
    return {'status': 'partial' if partial else 'ok',
            'rows': [{'report_date': k, **{n: round(v, 6) for n, v in days[k].items()}} for k in sorted(days)]}


def pending(client, project, region):
    from google.cloud import bigquery
    sql = (f'SELECT report_date, SUM(purchases) n, SUM(amount_usd) usd, SUM(IF(is_subscription, amount_usd, 0)) sub_usd '
           f'FROM `{project}.vm_analytics.bi_iap_pending` GROUP BY 1 ORDER BY 1')
    job = client.query(sql, location=region, job_config=bigquery.QueryJobConfig(use_legacy_sql=False, maximum_bytes_billed=64 * 1024 ** 2))
    return {'status': 'ok', 'rows': [{'report_date': r['report_date'].isoformat(), 'n': int(r['n']), 'usd': float(r['usd'] or 0),
                                      'sub_usd': float(r['sub_usd'] or 0)} for r in job.result(timeout=60)]}


def waiting(client, project, region):
    from google.cloud import bigquery
    sql = (f'SELECT report_date, SUM(orders) n, SUM(amount_usd) usd, SUM(estimated_usd) est_usd, SUM(orders_without_price) no_price_n '
           f'FROM `{project}.vm_analytics.bi_pending_orders` GROUP BY 1 ORDER BY 1')
    job = client.query(sql, location=region, job_config=bigquery.QueryJobConfig(use_legacy_sql=False, maximum_bytes_billed=64 * 1024 ** 2))
    return {'status': 'ok', 'rows': [{'report_date': r['report_date'].isoformat(), 'n': int(r['n']), 'usd': float(r['usd'] or 0),
                                      'est_usd': float(r['est_usd'] or 0), 'no_price_n': int(r['no_price_n'] or 0)} for r in job.result(timeout=60)]}


def register(app, require_auth, bq_client, project, region):
    prop, ads = os.environ.get('GA4_PROPERTY_ID', ''), os.environ.get('ADS_FROM_ADMOB', '') == '1'
    lock, cache = threading.Lock(), {}

    def session():
        import google.auth
        from google.auth.transport.requests import AuthorizedSession
        return AuthorizedSession(google.auth.default(scopes=[SCOPE])[0])

    def part(name, load):
        """Each source fails on its own; the last good answer is kept and marked stale."""
        hit = cache.get(name)
        if hit and time.monotonic() < hit[0]:
            return hit[1]
        try:
            value, keep = load(), OK_SECONDS
        except NoAccess:
            value, keep = {'status': 'no_access', 'rows': []}, RETRY_SECONDS
        except Exception:
            logging.exception('store revenue source %s failed', name)
            old = hit[1] if hit and hit[1]['rows'] else None
            value, keep = ({**old, 'stale': True} if old else {'status': 'error', 'rows': []}), RETRY_SECONDS
        cache[name] = (time.monotonic() + keep, value)
        return value

    @app.get('/api/store-revenue')
    @require_auth
    def store_revenue():
        with lock:
            ga = part('analytics', lambda: analytics(session(), prop, ads)) if prop else {'status': 'no_access', 'rows': []}
            unpaid = part('pending', lambda: pending(bq_client(), project, region))
            orders = part('waiting', lambda: waiting(bq_client(), project, region))
        return jsonify({'ok': True, 'property': prop, 'analytics': ga, 'pending': unpaid, 'waiting': orders, 'adsFromAdmob': ads and ga['status'] in ('ok', 'partial')})
