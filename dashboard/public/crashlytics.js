/* Crashlytics tab (shared module). Display only; unknown values stay "—", never 0. */
(function () {
  const $ = id => document.getElementById(id);
  const num = v => validNum(v) ? Number(v).toLocaleString('vi-VN') : '—';
  // Never round 99.996% up to "100%": that would read as "no crash".
  const pc = v => { if (!validNum(v)) return '—'; const n = Number(v); const r = n < 100 && n > 99.99 ? 99.99 : n; return r.toLocaleString('vi-VN', {maximumFractionDigits: 2}) + '%'; };
  const day = d => String(d).slice(8, 10) + '/' + String(d).slice(5, 7);
  const when = t => { const d = new Date(t); return t && !Number.isNaN(d.getTime()) ? d.toLocaleString('vi-VN', {timeZone: 'Asia/Ho_Chi_Minh', day: '2-digit', month: '2-digit', year: 'numeric', hour: '2-digit', minute: '2-digit'}) : '—'; };
  const gb = v => validNum(v) ? (Number(v) / 1073741824).toLocaleString('vi-VN', {maximumFractionDigits: 1}) + ' GB' : '—';
  const TYPE = {FATAL: 'Crash', ANR: 'ANR (treo app)', NON_FATAL: 'Lỗi không crash'};
  const TCLS = {FATAL: 'crash', ANR: 'anr', NON_FATAL: 'nf'};
  const STATE = {OPEN: 'Đang mở', CLOSED: 'Đã đóng', MUTED: 'Đã tắt theo dõi'};
  const SIGNAL = {SIGNAL_FRESH: 'Lỗi mới', SIGNAL_REGRESSED: 'Tái phát', SIGNAL_EARLY: 'Crash ngay khi mở', SIGNAL_REPETITIVE: 'Lặp lại nhiều'};
  const st = {days: 30, type: 'ALL', state: 'OPEN', open: null, shown: null, more: false};
  const verCmp = (a, b) => { const x = String(a).match(/\d+/g) || [], y = String(b).match(/\d+/g) || []; for (let i = 0; i < Math.max(x.length, y.length); i++) { const d = Number(x[i] || 0) - Number(y[i] || 0); if (d) return d; } return 0; };
  const details = {};
  const MIN_SESSIONS = 20;
  const rated = r => validNum(r.crash_free_sessions) && !r.partial && Number(r.sessions) >= MIN_SESSIONS;
  const safeUrl = u => /^https:\/\/console\.firebase\.google\.com\//.test(String(u || '')) ? u : '';

  window.VMCrash = {
    url: force => '/api/crash/overview?days=' + st.days + (force ? '&force=1' : ''),
    get days() { return st.days; }
  };

  const css = document.createElement('style');
  css.textContent = `
#crashlytics{--c-crash:#ec4647;--c-anr:#f2a600;--c-line:#257de0}
body.crash-tab #dateBar,body.crash-tab #freshBanner{display:none}
.cr-bar{display:flex;gap:8px;align-items:center;flex-wrap:wrap;margin-bottom:14px}
.cr-seg{display:inline-flex;border:1px solid #d4dfee;border-radius:9px;overflow:hidden;background:#fff}
.cr-seg button{border:0;background:transparent;padding:7px 13px;font:inherit;font-size:12px;cursor:pointer;color:#53667f}
.cr-seg button[aria-pressed=true]{background:#2859d9;color:#fff;font-weight:650}
.cr-seg button:focus-visible,.cr-row:focus-visible{outline:2px solid #2859d9;outline-offset:-2px}
.cr-link{margin-left:auto;font-size:12px;color:#2859d9;text-decoration:none;font-weight:650}
.cr-note{border-radius:12px;padding:12px 16px;margin-bottom:12px;font-size:13px;line-height:1.6;border:1px solid #dce7f8;background:#eef4fd;color:#294d75}
.cr-note.warn{background:#fff7ea;border-color:#f1d9ae;color:#6d4a12}
.cr-legend{display:flex;gap:16px;font-size:12px;color:#53667f;margin:2px 0 8px}
.cr-legend i{display:inline-block;width:10px;height:10px;border-radius:3px;margin-right:6px;vertical-align:-1px}
.cr-chart{position:relative}.cr-chart svg{display:block;width:100%;height:auto}
.cr-chart text{font:12px system-ui,-apple-system,Segoe UI,sans-serif;fill:#5d718d;font-variant-numeric:tabular-nums}
.cr-hit{fill:transparent}.cr-hit:hover,.cr-hit:focus{fill:#2859d90d;outline:none}
.cr-tip{position:absolute;top:4px;z-index:5;background:#fff;border:1px solid #c7d8f0;border-radius:10px;box-shadow:0 10px 32px #142c4f2e;padding:10px 12px;font-size:12px;line-height:1.55;pointer-events:none;min-width:180px;color:#172a45}
.cr-tip[hidden]{display:none}.cr-tip b{float:right;margin-left:14px;font-variant-numeric:tabular-nums}
.cr-row{cursor:pointer}.cr-row:hover td{background:#f6f9fe}.cr-row[aria-expanded=true] td{background:#eef4fd}
#crMetrics{grid-template-columns:repeat(3,minmax(0,1fr))}
.cr-title{font-weight:650;white-space:normal;overflow-wrap:anywhere}.cr-sub{font-size:12px;color:#60718a;white-space:normal;overflow-wrap:anywhere;max-width:620px;display:-webkit-box;-webkit-line-clamp:3;-webkit-box-orient:vertical;overflow:hidden}
.cr-half .cr-chart text{font-size:17px}
.cr-tag{display:inline-block;font-size:11px;font-weight:650;border-radius:6px;padding:2px 8px;white-space:nowrap;border:1px solid #dbe5f2;background:#f4f7fc;color:#415975}
.cr-tag.crash{background:#fdeceb;border-color:#f5c9c8;color:#9d2322}.cr-tag.anr{background:#fff5df;border-color:#f0d8a1;color:#7a5200}.cr-tag.sig{background:#e9f0ff;border-color:#c4d6fb;color:#1d4bb8}
#crDayTable td.r,#crIssues td.r,#crVersions td.r,#crOs td.r,#crDevices td.r,.cr-detail td.r{text-align:right;font-variant-numeric:tabular-nums}
#crDayTable th.r,#crIssues th.r,#crVersions th.r,#crOs th.r,#crDevices th.r,.cr-detail th.r{text-align:right}
.cr-detail{padding:6px 2px 10px}.cr-cols{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:14px;margin-bottom:12px}
.cr-cols h4,.cr-detail h4{margin:8px 0 6px;font-size:12px;color:#294d75}
.cr-stack{background:#0f1c2e;color:#d7e2f2;border-radius:10px;padding:12px 14px;font:12px/1.6 ui-monospace,Consolas,monospace;overflow:auto;max-height:340px;white-space:pre}
.cr-stack .own{color:#ffd479;font-weight:700}.cr-stack .msg{color:#ff9b93}
.cr-crumb{font-size:12px;color:#435d80;line-height:1.7}
.cr-more{margin-top:10px}
.cr-daytable{margin-top:10px;font-size:12px}.cr-daytable summary{cursor:pointer;color:#2859d9;font-weight:650}.cr-daytable .tablewrap{max-height:300px;overflow:auto;margin-top:8px}
@media(max-width:900px){#crMetrics{grid-template-columns:repeat(2,minmax(0,1fr))}.cr-cols{grid-template-columns:1fr}.cr-link{margin-left:0}}`;
  document.head.appendChild(css);

  $('crashlytics').innerHTML = `
<div class="cr-bar"><div class="cr-seg" id="crDays" role="group" aria-label="Khoảng thời gian"></div><span class="tiny" id="crStamp"></span><a class="cr-link" id="crConsole" target="_blank" rel="noopener" hidden>Mở Firebase Crashlytics ↗</a></div>
<div id="crNotes" aria-live="polite"></div>
<div class="metrics" id="crMetrics"></div>
<div class="grid2"><div class="panel"><h3>Số lần crash và ANR mỗi ngày</h3><p class="desc">Ngày theo giờ UTC (từ 7:00 sáng đến 7:00 sáng hôm sau, giờ Việt Nam). Cột cuối là hôm nay, chưa đủ ngày.</p><div class="cr-legend"><span><i style="background:var(--c-crash)"></i>Crash</span><span><i style="background:var(--c-anr)"></i>ANR</span></div><div class="cr-chart" id="crDaily"></div><details class="cr-daytable"><summary>Xem số liệu từng ngày</summary><div class="tablewrap" id="crDayTable"></div></details></div>
<div class="panel cr-half"><h3>Tỷ lệ phiên không crash mỗi ngày</h3><p class="desc">Càng gần 100% càng tốt. Ngày có dưới ${MIN_SESSIONS} phiên đo được thì để trống, vì chỉ một lần crash cũng làm tỷ lệ sụt mạnh.</p><div class="cr-chart" id="crFree"></div></div></div>
<div class="panel" style="margin-top:16px"><h3>Danh sách lỗi</h3><p class="desc">Xếp theo số lần xảy ra. Bấm vào một dòng để xem stack trace, phiên bản và thiết bị bị ảnh hưởng.</p>
<div class="cr-bar"><div class="cr-seg" id="crType" role="group" aria-label="Loại lỗi"></div><div class="cr-seg" id="crState" role="group" aria-label="Trạng thái lỗi"></div></div><div class="tablewrap" id="crIssues"></div></div>
<div class="panel" style="margin-top:16px"><h3>Độ ổn định theo phiên bản app</h3><p class="desc">Xếp theo số người dùng. Tỷ lệ của phiên bản dưới 50 người dùng rất dễ dao động, chỉ nên tham khảo.</p><div class="tablewrap" id="crVersions"></div></div>
<div class="grid2" style="margin-top:16px"><div class="panel"><h3>Thiết bị gặp nhiều sự cố nhất</h3><p class="desc">Crash + ANR trong kỳ.</p><div class="tablewrap" id="crDevices"></div></div><div class="panel"><h3>Phiên bản Android</h3><p class="desc">Crash + ANR trong kỳ.</p><div class="tablewrap" id="crOs"></div></div></div>
<p class="footer-note">Nguồn: Firebase Crashlytics API (chỉ đọc, lưu 90 ngày, làm mới tối đa 15 phút một lần, không tốn phí BigQuery). Số người dùng và số phiên do Google ước tính gần đúng.</p>`;

  const seg = (id, items, cur, cb) => {
    $(id).innerHTML = items.map(([v, l]) => `<button type="button" data-v="${v}" aria-pressed="${String(v) === String(cur)}">${esc(l)}</button>`).join('');
    $(id).querySelectorAll('button').forEach(b => b.addEventListener('click', () => cb(b.dataset.v)));
  };
  const data = () => (db.crash || [])[0];
  const table = (head, rows) => `<table><thead><tr>${head.map(h => `<th${h[1] ? ' class="r"' : ''}>${h[0]}</th>`).join('')}</tr></thead><tbody>${rows.join('')}</tbody></table>`;
  const none = t => `<div class="empty">${esc(t)}</div>`;
  const card = (label, value, note, help) => `<div class="metric"><div class="metric-top"><span class="statlabel">${label}</span><span class="help-dot" title="${esc(help)}">?</span></div><div class="kpi">${value}</div><div class="note">${note}</div></div>`;

  /* Share of active users Crashlytics can see: latest day present in both sources. Same-day GA4 (VN day) vs Crashlytics (UTC day), so approximate. */
  function coverage(d) {
    const ga = {}; (db.bi_kpi || []).forEach(r => { if (validNum(r.dau) && Number(r.dau) > 0) ga[String(r.report_date)] = Number(r.dau); });
    const hit = d.daily.filter(x => !x.partial && validNum(x.measured_users) && ga[x.date]).pop();
    return hit ? {date: hit.date, seen: hit.measured_users, dau: ga[hit.date], share: Math.min(1, hit.measured_users / ga[hit.date])} : null;
  }

  function notes(d) {
    const out = [], n = [], f = d.fatal || {}, a = d.anr || {};
    const open = d.issues.filter(i => i.state === 'OPEN' && i.type !== 'NON_FATAL');
    const by = open.slice().sort((x, y) => (y.events || 0) - (x.events || 0));
    const fresh = open.filter(i => i.signals.includes('SIGNAL_FRESH')).length, back = open.filter(i => i.signals.includes('SIGNAL_REGRESSED')).length;
    if (!f.events && !a.events) n.push(`<b>Không ghi nhận crash hay ANR nào trong ${d.days} ngày qua.</b>`);
    else {
      n.push(`<b>${num(open.length)} lỗi crash/ANR đang mở</b>${fresh ? `, trong đó ${num(fresh)} lỗi mới` : ''}${back ? `, ${num(back)} lỗi tái phát` : ''}.`);
      if (by[0]) n.push(`Nên xem trước: <b>${esc(by[0].title)}</b> (${num(by[0].events)} lần, ${num(by[0].users)} người).`);
      const muted = d.issues.filter(i => i.state === 'MUTED' && i.type === 'FATAL').reduce((s, i) => s + (i.events || 0), 0);
      if (muted && f.events) n.push(`Lưu ý: ${num(muted)}/${num(f.events)} lần crash thuộc các lỗi đã bị tắt theo dõi (muted), nên không nằm trong danh sách "Đang mở".`);
    }
    out.push(`<div class="cr-note">${n.join(' ')}</div>`);
    const c = coverage(d);
    if (c && c.share < .5) out.push(`<div class="cr-note warn"><b>⚠ Crashlytics chỉ thấy khoảng ${(100 * c.share).toLocaleString('vi-VN', {maximumFractionDigits: 1})}% người dùng</b> (ngày ${day(c.date)}: ${num(c.seen)} trên ${num(c.dau)} người hoạt động theo GA4). Các bản app không gửi báo cáo crash sẽ không xuất hiện ở đây, nên ít lỗi không có nghĩa là app ổn định.</div>`);
    if (f.events && !f.impacted_sessions) out.push(`<div class="cr-note warn"><b>⚠ ${num(f.events)} lần crash không gắn được với phiên nào</b>, thường do app hỏng ngay lúc khởi động hoặc máy kiểm thử tự động. Chúng không được tính vào tỷ lệ "không crash", nên con số 100% ở dưới chưa phản ánh các crash này.</div>`);
    if (d.issues_truncated) out.push('<div class="cr-note warn">Chỉ hiển thị 100 lỗi nhiều nhất trong kỳ.</div>');
    $('crNotes').innerHTML = out.join('');
  }

  const versus = (cur, prev, days, users) => !validNum(prev) || !validNum(cur) ? (days > 30 ? 'Không có kỳ trước để so sánh (API lưu 90 ngày)' : 'Chưa có dữ liệu kỳ trước') : !prev && !(users >= 50) ? 'Kỳ trước quá ít người dùng để so sánh' : `Kỳ ${days} ngày trước: ${num(prev)}`;
  function metrics(d) {
    const f = d.fatal || {}, a = d.anr || {}, p = d.previous || {}, c = coverage(d);
    $('crMetrics').innerHTML = [
      card('Phiên không crash', pc(f.crash_free_sessions), validNum(f.total_sessions) ? `Trên ${num(f.total_sessions)} phiên đo được` : 'Chưa đo được phiên nào', 'Tỷ lệ phiên sử dụng không bị crash.'),
      card('Người dùng không crash', pc(f.crash_free_users), validNum(f.total_users) ? `Trên ${num(f.total_users)} người đo được` : 'Chưa đo được người dùng nào', 'Tỷ lệ người dùng không gặp crash nào trong kỳ. Kỳ càng dài, tỷ lệ này càng thấp.'),
      card('Số lần crash', num(f.events), `${num(f.impacted_users)} người bị ảnh hưởng<br>${versus(f.events, p.fatal && p.fatal.events, d.days, (p.fatal || {}).total_users)}`, 'App bị đóng đột ngột (FATAL).'),
      card('Số lần ANR (treo app)', num(a.events), `${num(a.impacted_users)} người bị ảnh hưởng<br>${versus(a.events, p.anr && p.anr.events, d.days, (p.fatal || {}).total_users)}`, 'Application Not Responding: app đứng, không phản hồi thao tác.'),
      card('Lỗi không crash', num((d.nonfatal || {}).events), `${num((d.nonfatal || {}).impacted_users)} người bị ảnh hưởng`, 'Lỗi do app tự bắt và gửi lên (NON_FATAL), app vẫn chạy tiếp.'),
      card('Độ phủ theo dõi', c ? (100 * c.share).toLocaleString('vi-VN', {maximumFractionDigits: 1}) + '%' : '—', c ? `Ngày ${day(c.date)}: ${num(c.seen)} / ${num(c.dau)} người` : 'Cần có dữ liệu GA4 để so sánh', 'Người dùng Crashlytics đo được chia cho DAU trong GA4. Hai nguồn chia ngày lệch 7 giờ nên chỉ là ước lượng.')
    ].join('');
  }

  const nice = m => { if (m <= 4) return [4, 1]; const p = 10 ** Math.floor(Math.log10(m / 4)); const s = [1, 2, 2.5, 5, 10].map(x => x * p).find(x => x * 4 >= m && Number.isInteger(x)) || Math.ceil(m / 4); return [s * 4, s]; };
  function frame(el, rows, ticks, y, marks, tip) {
    const L = 62, R = 610, T = 14, B = 190, w = (R - L) / rows.length;
    const every = Math.max(1, Math.ceil(rows.length / 7));
    el.innerHTML = `<svg viewBox="0 0 620 220" role="group">` +
      ticks.map(t => `<line x1="${L}" x2="${R}" y1="${y(t.v)}" y2="${y(t.v)}" stroke="${t.base ? '#a9b9cd' : '#e6edf7'}"/><text x="${L - 8}" y="${y(t.v) + 4}" text-anchor="end">${t.l}</text>`).join('') +
      marks(i => L + w * i + w / 2, w, B) +
      rows.map((r, i) => i % every === 0 ? `<text x="${L + w * i + w / 2}" y="210" text-anchor="middle">${day(r.date)}</text>` : '').join('') +
      rows.map((r, i) => `<rect class="cr-hit" data-i="${i}" x="${L + w * i}" y="${T - 8}" width="${w}" height="${B - T + 8}" tabindex="0" aria-label="${esc(tip(r).replace(/<[^>]+>/g, ' '))}"/>`).join('') +
      `</svg><div class="cr-tip" hidden></div>`;
    const box = el.querySelector('.cr-tip');
    chartHover(el.querySelector('svg'), rows.map((_, i) => L + w * i + w / 2), i => {   // chartHover: in the page itself, shared by all charts
      box.innerHTML = tip(rows[i]); box.hidden = false;
      const W = el.clientWidth, x = (L + w * i + w / 2) / 620 * W;
      box.style.left = Math.max(0, x > W / 2 ? x - box.offsetWidth - 12 : x + 12) + 'px';
    }, () => { box.hidden = true; });
  }
  const top4 = (x, y, w, h) => { const r = Math.min(4, h, w / 2); return `M${x},${y + h}V${y + r}Q${x},${y} ${x + r},${y}H${x + w - r}Q${x + w},${y} ${x + w},${y + r}V${y + h}Z`; };
  function charts(d) {
    const rows = d.daily, T = 14, B = 190;
    const [max, step] = nice(Math.max(0, ...rows.map(r => (r.crash || 0) + (r.anr || 0))));
    const y = v => B - v / max * (B - T);
    frame($('crDaily'), rows, [0, 1, 2, 3, 4].map(i => ({v: i * step, l: num(i * step), base: !i})), y, (cx, w) => rows.map((r, i) => {
      const bw = Math.min(24, Math.max(2, w - 2)), x = cx(i) - bw / 2, c = r.crash || 0, a = r.anr || 0, hc = B - y(c), ha = B - y(a);
      const lift = c && a ? 2 : 0;
      return (c ? (a ? `<rect x="${x}" y="${B - hc}" width="${bw}" height="${hc}" fill="var(--c-crash)"/>` : `<path d="${top4(x, B - hc, bw, hc)}" fill="var(--c-crash)"/>`) : '') + (a ? `<path d="${top4(x, B - hc - ha, bw, Math.max(1, ha - lift))}" fill="var(--c-anr)"/>` : '');
    }).join(''), r => `<div><strong>Ngày ${day(r.date)}</strong>${r.partial ? ' (chưa đủ ngày)' : ''}</div><div>Crash <b>${num(r.crash)}</b></div><div>ANR <b>${num(r.anr)}</b></div><div>Người bị crash <b>${num(r.crash_users)}</b></div>`);
    $('crDayTable').innerHTML = table([['Ngày'], ['Crash', 1], ['ANR', 1], ['Người bị crash', 1], ['Phiên đo được', 1], ['Phiên không crash', 1]], rows.slice().reverse().map(r => `<tr><td>${day(r.date)}${r.partial ? ' (chưa đủ ngày)' : ''}</td><td class="r">${num(r.crash)}</td><td class="r">${num(r.anr)}</td><td class="r">${num(r.crash_users)}</td><td class="r">${num(r.sessions)}</td><td class="r">${pc(r.crash_free_sessions)}</td></tr>`));
    const free = rows.filter(rated);
    if (!free.length) { $('crFree').innerHTML = none(`Chưa có ngày nào đủ ${MIN_SESSIONS} phiên đo được trong kỳ này`); return; }
    const low = Math.min(...free.map(r => Number(r.crash_free_sessions)));
    const lo = low >= 99 ? 99 : low >= 98 ? 98 : low >= 96 ? 96 : low >= 90 ? 90 : low >= 80 ? 80 : low >= 50 ? 50 : 0;
    const yy = v => B - (v - lo) / (100 - lo) * (B - T);
    frame($('crFree'), rows, [0, 1, 2, 3, 4].map(i => { const v = lo + (100 - lo) * i / 4; return {v, l: v.toLocaleString('vi-VN', {maximumFractionDigits: 2}) + '%', base: !i}; }), yy, cx => {
      const runs = []; let run = [];
      rows.forEach((r, i) => { if (rated(r)) run.push([cx(i), yy(Number(r.crash_free_sessions))]); else if (run.length) { runs.push(run); run = []; } });
      if (run.length) runs.push(run);
      return runs.map(g => g.length > 1 ? `<polyline points="${g.map(p => p.join(',')).join(' ')}" fill="none" stroke="var(--c-line)" stroke-width="2" stroke-linejoin="round" stroke-linecap="round"/>` : `<circle cx="${g[0][0]}" cy="${g[0][1]}" r="4" fill="var(--c-line)"/>`).join('') +
        (runs.length ? (p => `<circle cx="${p[0]}" cy="${p[1]}" r="4" fill="var(--c-line)" stroke="#fff" stroke-width="2"/>`)(runs[runs.length - 1].slice(-1)[0]) : '');
    }, r => `<div><strong>Ngày ${day(r.date)}</strong></div><div>Phiên không crash <b>${r.partial ? 'chưa đủ ngày' : pc(r.crash_free_sessions)}</b></div><div>Phiên đo được <b>${num(r.sessions)}</b></div>`);
  }

  function list(d) {
    const rows = d.issues.filter(i => (st.type === 'ALL' || i.type === st.type) && (st.state === 'ALL' || i.state === st.state));
    const shown = st.more ? rows : rows.slice(0, 15);
    if (!rows.length) { $('crIssues').innerHTML = none(d.issues.length ? 'Không có lỗi nào khớp bộ lọc đang chọn' : `Không có lỗi nào trong ${d.days} ngày qua`); return; }
    $('crIssues').innerHTML = table([['Lỗi'], ['Loại'], ['Trạng thái'], ['Số lần', 1], ['Người bị', 1], ['Phiên bản']], shown.map(i => {
      const vs = [i.first_version, i.last_version].filter(Boolean).sort(verCmp);   // API order is first seen, last seen: it can run backwards
      const v = vs.length > 1 && vs[0] !== vs[1] ? `${esc(vs[0])} → ${esc(vs[1])}` : esc(vs[0] || '—');
      const on = st.open === i.id;
      return `<tr class="cr-row" tabindex="0" role="button" aria-expanded="${on}" data-id="${esc(i.id)}"><td><div class="cr-title">${esc(i.title)}</div><div class="cr-sub">${esc(i.subtitle)}</div>${i.signals.map(s => `<span class="cr-tag sig">${esc(SIGNAL[s] || s)}</span>`).join(' ')}</td><td><span class="cr-tag ${TCLS[i.type] || ''}">${esc(TYPE[i.type] || i.type)}</span></td><td>${esc(STATE[i.state] || i.state)}</td><td class="r">${num(i.events)}</td><td class="r">${num(i.users)}</td><td>${v}</td></tr>` +
        (on ? `<tr><td colspan="6"><div class="cr-detail" id="crDetail">${detail(i)}</div></td></tr>` : '');
    })) + (rows.length > 15 ? `<button class="ghost cr-more" id="crMore" type="button">${st.more ? 'Thu gọn' : `Xem tất cả ${num(rows.length)} lỗi`}</button>` : '');
    $('crMore')?.addEventListener('click', () => { st.more = !st.more; list(d); });
    $('crIssues').querySelectorAll('.cr-row').forEach(r => {
      const go = () => { st.open = st.open === r.dataset.id ? null : r.dataset.id; list(d); if (st.open) load(st.open); };
      r.addEventListener('click', go);
      r.addEventListener('keydown', e => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); go(); } });
    });
  }

  const small = (title, rows) => `<div><h4>${title}</h4>${rows.length ? table([['Tên'], ['Số lần', 1], ['Người', 1]], rows.map(r => `<tr><td>${esc(r.name)}</td><td class="r">${num(r.events)}</td><td class="r">${num(r.impacted_users)}</td></tr>`)) : none('Không có')}</div>`;
  function detail(i) {
    const x = details[i.id + '|' + st.days], uri = safeUrl(i.uri);
    const link = uri ? `<a class="cr-link" style="margin:0" href="${esc(uri)}" target="_blank" rel="noopener">Xem đầy đủ trên Firebase ↗</a>` : '';
    if (!x) return '<div class="caption-muted">Đang tải chi tiết lỗi…</div>';
    if (x.error) return `<div class="caption-muted">${esc(x.error)}</div>${link}`;
    const e = x.events.find(v => v.stacks.length) || x.events[0];   // some ANR records come without a stack
    const stack = e ? e.stacks.map(s => `<span class="msg">${esc(s.title || '')}${s.message ? '\n' + esc(s.message) : ''}</span>\n` + s.frames.map(f => `<span class="${f.blamed || f.own ? 'own' : ''}">  at ${esc(f.symbol || '?')} (${esc(f.file || f.library || '?')}${f.line && f.line !== '0' ? ':' + esc(f.line) : ''})</span>`).join('\n')).join('\n\n') : '';
    return `<div class="cr-cols">${small('Theo phiên bản app', x.versions)}${small('Theo Android', x.os)}${small('Theo thiết bị', x.devices)}</div>` +
      (e ? `<h4>Lần gần nhất: ${when(e.time)} · ${esc(e.device || '—')} · Android ${esc(e.os || '—')} · bản ${esc(e.version || '—')} · ${e.process === 'BACKGROUND' ? 'app chạy nền' : e.process === 'FOREGROUND' ? 'đang mở app' : '—'}${validNum(e.memory_free) ? ' · RAM trống ' + gb(e.memory_free) : ''}${validNum(e.storage_free) ? ' · bộ nhớ trống ' + gb(e.storage_free) : ''}</h4>${stack ? `<div class="cr-stack">${stack}</div>` : '<div class="caption-muted">Firebase không ghi được stack trace cho lỗi này.</div>'}` : '<div class="caption-muted">Không còn bản ghi chi tiết cho lỗi này.</div>') +
      (e && e.breadcrumbs.length ? `<h4>Thao tác ngay trước khi lỗi</h4><div class="cr-crumb">${e.breadcrumbs.map(b => `${new Date(b.time).toLocaleTimeString('vi-VN', {timeZone: 'Asia/Ho_Chi_Minh'})} · ${esc(b.title || '')}${b.screen ? ' (' + esc(b.screen) + ')' : ''}`).join('<br>')}</div>` : '') +
      `<div style="margin-top:10px">${link}</div>`;
  }
  async function load(id) {
    const key = id + '|' + st.days;
    if (details[key] && !details[key].error) return;
    try {
      const r = await window.VMFetch('/api/crash/issue/' + encodeURIComponent(id) + '?days=' + st.days);
      details[key] = r;
    } catch (e) { details[key] = {error: e.message || 'Không tải được chi tiết lỗi'}; }
    if (st.open === id && data()) list(data());
  }

  const stable = v => `<td class="r">${num(v.total_users)}</td><td class="r">${num(v.events)}</td>`;
  function tables(d) {
    $('crVersions').innerHTML = d.versions.length ? table([['Phiên bản'], ['Người dùng', 1], ['Crash', 1], ['ANR', 1], ['Người không crash', 1], ['Phiên không crash', 1]], d.versions.map(v => `<tr><td>${esc(v.name)} ${v.released ? '<span class="cr-tag">Đang phát hành</span>' : ''}</td>${stable(v)}<td class="r">${num(v.anr)}</td><td class="r">${pc(v.crash_free_users)}</td><td class="r">${pc(v.crash_free_sessions)}</td></tr>`)) : none('Chưa có phiên bản nào gửi dữ liệu trong kỳ');
    const simple = (rows, name) => { const r = rows.filter(x => x.events); return r.length ? table([[name], ['Sự cố', 1], ['Người bị', 1]], r.map(x => `<tr><td>${esc(x.name)}${x.marketing && !x.name.includes(x.marketing) ? `<div class="cr-sub">${esc(x.marketing)}</div>` : ''}</td><td class="r">${num(x.events)}</td><td class="r">${num(x.impacted_users)}</td></tr>`)) : none('Không có sự cố trong kỳ'); };
    $('crDevices').innerHTML = simple(d.devices, 'Thiết bị'); $('crOs').innerHTML = simple(d.os, 'Phiên bản');
  }

  function controls() {
    seg('crDays', [[7, '7 ngày'], [30, '30 ngày'], [90, '90 ngày']], st.days, v => { st.days = Number(v); st.open = null; st.more = false; controls(); window.VMReloadCrash?.(); });
    seg('crType', [['ALL', 'Tất cả'], ['FATAL', 'Crash'], ['ANR', 'ANR'], ['NON_FATAL', 'Không crash']], st.type, v => { st.type = v; st.open = null; controls(); if (data()) list(data()); });
    seg('crState', [['OPEN', 'Đang mở'], ['MUTED', 'Đã tắt theo dõi'], ['CLOSED', 'Đã đóng'], ['ALL', 'Tất cả']], st.state, v => { st.state = v; st.open = null; controls(); if (data()) list(data()); });
  }

  window.renderCrash = function () {
    const d = data(), sig = d ? d.refreshedAtUtc + '|' + d.days + '|' + (db.bi_kpi || []).length : 'none';
    if (sig === st.shown) return;          // keep the opened issue when another dataset arrives
    st.shown = sig;
    if (!d) {
      Object.keys(details).forEach(k => delete details[k]); st.open = null;
      $('crStamp').textContent = ''; $('crConsole').hidden = true; $('crNotes').innerHTML = '';
      $('crDayTable').innerHTML = '';
      ['crMetrics', 'crDaily', 'crFree', 'crIssues', 'crVersions', 'crDevices', 'crOs'].forEach(i => { $(i).innerHTML = none('Đăng nhập để xem dữ liệu Crashlytics'); });
      return;
    }
    $('crStamp').textContent = 'Cập nhật ' + when(d.refreshedAtUtc);
    const c = safeUrl(d.console); $('crConsole').hidden = !c; if (c) $('crConsole').href = c;
    notes(d); metrics(d); charts(d); list(d); tables(d);
  };
  const mark = () => document.body.classList.toggle('crash-tab', document.querySelector('[data-tab].active')?.dataset.tab === 'crashlytics');
  document.querySelectorAll('[data-tab]').forEach(b => b.addEventListener('click', mark));
  controls(); mark(); window.renderCrash();
})();
