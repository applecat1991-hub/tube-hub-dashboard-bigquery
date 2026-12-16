from pathlib import Path
import re
import subprocess
import unittest

ROOT = Path(__file__).resolve().parents[1]
HTML = (ROOT / 'public/index.html').read_text(encoding='utf-8')

class TestTrendAxisTooltip(unittest.TestCase):
    def test_has_axis_and_tooltip_without_new_data_dependencies(self):
        self.assertIn('function trendNiceAxis(vals)', HTML)
        self.assertIn('class="trend-axis-label"', HTML)
        self.assertIn('data-trend-point=', HTML)
        self.assertIn('function bindTrendTooltip(rows,key)', HTML)
        self.assertIn('So với ngày trước:', HTML)
        self.assertIn('Không đủ dữ liệu của ngày liền trước', HTML)
        self.assertIn('trend-chart-help', HTML)
        self.assertIn('VM_R4_AD_EXPOSURE_BUILD_20261116_TREND_AXES_TOOLTIP', HTML)
    def test_chart_svg_output_for_gaps_and_axis_labels(self):
        # Execute only pure chart functions in node without Firebase/network/browser.
        from_text = HTML.index('const trendMetricLabels=')
        to_text = HTML.index('function bindTrendTooltip(rows,key){', from_text)
        funcs = HTML[from_text:to_text]
        prelude = r"""
const validNum=v=>v!==null&&v!==undefined&&v!==''&&Number.isFinite(Number(v));
const esc=s=>String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const fmtDate=d=>d.slice(8,10)+'/'+d.slice(5,7)+'/'+d.slice(0,4);
const number=v=>Number.isFinite(Number(v))?Number(v).toLocaleString('vi-VN'):'—';
const addDays=(date,n)=>{let d=new Date(date+'T12:00:00Z');d.setUTCDate(d.getUTCDate()+n);return d.toISOString().slice(0,10)};
const empty=()=>'';
"""
        js = prelude + funcs + r"""
const rows=[
 {report_date:'2026-11-10',dau:5400,new_users:600,download_success:13000,extract_success:11000},
 {report_date:'2026-11-11',dau:5600,new_users:610,download_success:15586,extract_success:10906},
 {report_date:'2026-11-13',dau:5500,new_users:620,download_success:14800,extract_success:10400},
];
let html=smallLine(rows,'download_success');
if(!html.includes('13.000')||!html.includes('16.000'))throw Error('Y axis not numeric');
if((html.match(/data-trend-point=/g)||[]).length!==3)throw Error('missing per-date zones');
if((html.match(/<polyline/g)||[]).length!==1)throw Error('should not connect across missing dates');
if(!html.includes('role="status"')||!html.includes('aria-label="Ngày 11/11/2026'))throw Error('tooltip/accessibility missing');
if(trendNiceAxis([13773,14398,15586]).lo>=13773)throw Error('axis bottom incorrect');
"""
        completed=subprocess.run(['node','-e',js],capture_output=True,text=True,check=False)
        self.assertEqual(completed.returncode,0,completed.stderr)

if __name__=='__main__': unittest.main()
