"""Accept sign-ins made on a shared sign-in page. Shared module.

The dashboard keeps its own ALLOWED_EMAILS; this module only decides which Firebase login is genuine.
  LOGIN_PROJECTS    other Firebase projects whose Google sign-in is accepted. Empty = own project only.
  LOGIN_GOOGLE_IDS  "email:google_id,..." for those projects, or "*" to skip the check.
An Owner of the login project can change the e-mail stored on a Firebase user, but not the Google account ID
behind a Google sign-in. So where the Owners differ, the ID must match too. Missing setting = refused.
"""
import base64
import json
import os
import threading

_lock = threading.Lock()


def _csv(name):
    return [x.strip() for x in os.environ.get(name, '').split(',') if x.strip()]


LOGIN_PROJECTS = frozenset(_csv('LOGIN_PROJECTS'))
_ids = _csv('LOGIN_GOOGLE_IDS')
SKIP_ID_CHECK = _ids == ['*']
GOOGLE_IDS = {e.strip().lower(): i.strip() for e, _, i in (x.partition(':') for x in _ids) if e and i}


def _claimed_project(token):
    """Read the audience only to choose the verifier. Nothing is trusted before verify_id_token succeeds."""
    try:
        part = token.split('.')[1]
        return json.loads(base64.urlsafe_b64decode(part + '=' * (-len(part) % 4))).get('aud')
    except Exception:
        return None


def verify(token, own_project):
    import firebase_admin
    from firebase_admin import auth
    project = _claimed_project(token)
    if project == own_project or project not in LOGIN_PROJECTS:
        return auth.verify_id_token(token, check_revoked=False)
    name = 'login-' + project
    with _lock:
        try:
            app = firebase_admin.get_app(name)
        except ValueError:
            app = firebase_admin.initialize_app(options={'projectId': project}, name=name)
    decoded = auth.verify_id_token(token, app=app, check_revoked=False)
    login = decoded.get('firebase') or {}
    if login.get('sign_in_provider') != 'google.com':
        raise ValueError('only Google sign-in is accepted from another project')
    if not SKIP_ID_CHECK:
        expected = GOOGLE_IDS.get(str(decoded.get('email') or '').strip().lower())
        if not expected or (login.get('identities') or {}).get('google.com') != [expected]:
            raise ValueError('Google account ID is not registered for this dashboard')
    return decoded


def register(app, require_auth):
    from flask import jsonify

    @app.get('/api/me')
    @require_auth
    def hub_me():
        """200 = this account may open this dashboard. Used by the shared sign-in page."""
        return jsonify({'ok': True})
