from pathlib import Path
import re
import unittest

ROOT=Path(__file__).resolve().parents[1]

class LockedRoadmapContracts(unittest.TestCase):
    def test_six_sources_are_readonly(self):
        for path in sorted((ROOT/'sql').glob('0[1-6]*.sql')):
            with self.subTest(path=path.name):
                text='\n'.join(line for line in path.read_text().splitlines() if not line.lstrip().startswith('--'))
                # Prohibit DML/DDL outside comments. Does not execute BigQuery.
                self.assertIsNone(re.search(r'\b(?:INSERT|UPDATE|DELETE|MERGE|CREATE|ALTER|DROP|CALL|ML\.PREDICT|EXPORT|TRUNCATE)\b',text,re.I))
                self.assertRegex(text,r'\bSELECT\b')
    def test_no_new_model_scoring(self):
        for f in (ROOT/'app.py',ROOT/'public'/'index.html'):
            self.assertNotIn('ML.PREDICT(',f.read_text())
    def test_auth_fail_closed(self):
        src=(ROOT/'app.py').read_text()
        self.assertIn('@require_firebase_auth',src)
        self.assertIn('hub_login.verify(token[7:], PROJECT_ID)',src); self.assertIn('auth.verify_id_token',(ROOT/'hub_login.py').read_text(encoding='utf-8'))
        self.assertIn('email not in ALLOWED_EMAILS',src)
        self.assertIn('not ALLOWED_EMAILS',src)
        self.assertIn("'Cache-Control'] = 'private, no-store'",src)
    def test_no_uploaded_snapshot_defaults(self):
        src=(ROOT/'public'/'index.html').read_text()
        self.assertIn('original={daily:[],retention:[],funnel:[],ml:[],insights:[],health:[]}',src)
        self.assertNotIn('id="files"',src)
        self.assertIn('api/data/',src)
    def test_safe_bq_limits(self):
        s=(ROOT/'app.py').read_text()
        self.assertIn('maximum_bytes_billed=MAX_BYTES_BILLED',s)
        self.assertIn('location=REGION',s)
        self.assertIn("'2026-10-26' if dataset == 'ml'",s)

if __name__=='__main__': unittest.main()
