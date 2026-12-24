"""Shared-page login: real RS256 signatures checked by firebase_admin, only Google's key download is replaced."""
import os, sys, time, unittest
from pathlib import Path
from unittest import mock
R = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(R))
ENV = {'ALLOWED_EMAILS': 'boss@x.com,new@x.com,own@x.com', 'FIREBASE_WEB_API_KEY': 'k', 'LOGIN_PROJECTS': 'login-project', 'LOGIN_GOOGLE_IDS': 'boss@x.com:111'}
os.environ.update(ENV)
try:
    from cryptography.hazmat.primitives import serialization as ser
    from cryptography.hazmat.primitives.asymmetric import rsa
    from google.auth import credentials, crypt, jwt
    import app as A, hub_login as H
except ImportError:
    A = None


def key():
    k = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    return (k.private_bytes(ser.Encoding.PEM, ser.PrivateFormat.TraditionalOpenSSL, ser.NoEncryption()),
            k.public_key().public_bytes(ser.Encoding.PEM, ser.PublicFormat.SubjectPublicKeyInfo))


@unittest.skipIf(A is None, 'dashboard requirements are not installed')
class Login(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.good, cls.evil = key(), key()

    def token(self, email='boss@x.com', project='login-project', gid='111', provider='google.com', signer=None, **over):
        now = int(time.time())
        p = {'iss': 'https://securetoken.google.com/' + project, 'aud': project, 'sub': 'u1', 'iat': now - 5, 'auth_time': now - 5, 'exp': now + 600,
             'email': email, 'email_verified': True, 'firebase': {'sign_in_provider': provider, 'identities': {'google.com': [gid]}}, **over}
        return jwt.encode(crypt.RSASigner.from_string((signer or self.good)[0], 'kid1'), p).decode()

    def me(self, token, **cfg):
        cfg = {'SKIP_ID_CHECK': False, 'GOOGLE_IDS': {'boss@x.com': '111'}, 'LOGIN_PROJECTS': frozenset({'login-project'}), **cfg}
        with mock.patch('google.oauth2.id_token._fetch_certs', lambda *a, **k: {'kid1': self.good[1].decode()}), \
             mock.patch('google.auth.default', lambda *a, **k: (credentials.AnonymousCredentials(), 'p')), \
             mock.patch.multiple(H, **cfg), mock.patch.object(A, 'ALLOWED_EMAILS', frozenset({'boss@x.com', 'new@x.com', 'own@x.com'})):
            return A.app.test_client().get('/api/me', headers={'Authorization': 'Bearer ' + token} if token else {}).status_code

    def test_genuine_logins(self):
        self.assertEqual(self.me(self.token()), 200)
        self.assertEqual(self.me(self.token('own@x.com', A.PROJECT_ID, 'any')), 200)      # the dashboard's own login is unchanged
        self.assertEqual(self.me(self.token('new@x.com'), SKIP_ID_CHECK=True), 200)

    def test_refused(self):
        t = self.token
        for why, tok in {
            'no token': None, 'garbage': 'a.b.c', 'signed by someone else': t(signer=self.evil), 'other project': t(project='attacker'),
            'e-mail edited by a login-project owner': t(gid='999'), 'custom token': t(provider='custom'), 'password': t(provider='password'),
            'account ID not registered': t('new@x.com', gid='222'), 'expired': t(exp=int(time.time()) - 400, iat=int(time.time()) - 4000),
            'wrong issuer': t(iss='https://securetoken.google.com/' + A.PROJECT_ID),
            'two Google identities': t(firebase={'sign_in_provider': 'google.com', 'identities': {'google.com': ['999', '111']}}),
        }.items():
            self.assertEqual(self.me(tok), 401, why)

    def test_email_list_still_decides(self):
        self.assertEqual(self.me(self.token('stranger@x.com'), SKIP_ID_CHECK=True), 403)
        self.assertEqual(self.me(self.token(email_verified=False)), 403)

    def test_off_without_setting(self):
        self.assertEqual(self.me(self.token(), LOGIN_PROJECTS=frozenset()), 401)
        self.assertEqual(self.me(self.token(), GOOGLE_IDS={}), 401)


class Wiring(unittest.TestCase):
    def test_installed(self):
        src = (R / 'app.py').read_text(encoding='utf-8')
        self.assertEqual(src.count('hub_login.verify(token[7:], PROJECT_ID)'), 1)
        self.assertNotIn('verify_id_token(', src)
        self.assertIn('COPY hub_login.py', (R / 'Dockerfile').read_text())


if __name__ == '__main__':
    unittest.main()
