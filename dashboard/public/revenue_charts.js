/* Daily revenue line charts on the overview, ads and in-app purchase tabs. Display only.
   KPI rows the page already loaded + /api/store-revenue (renewals, refunds, unpaid purchases). Every note says what the figure holds. */
(function () {
  const COLOR = {total: '#257de0', ads: '#f47230', iap: '#00b894', wait: '#8a5cd6', refund: '#d6336c', cancel: '#53667f'};
  const SERIES = {
    total: {label: 'Tổng', get: r => add(r.rcAds, r.rcIap)},
    ads: {label: 'Quảng cáo', get: r => val(r.rcAds)},
    iap: {label: 'IAP', get: r => val(r.rcIap)},
    // Watched on their own, never added to the revenue lines. n: how many; unit: what one of them is called.
    wait: {label: 'Chờ thanh toán', get: r => r.rcWait, n: r => r.rcWaitN, unit: 'đơn', none: 'chưa đọc được'},
    refund: {label: 'Hoàn tiền', get: r => r.rcRefund, n: r => r.rcRefundN, unit: 'lượt', none: 'chưa có quyền xem'},
    cancel: {label: 'Huỷ gói', get: r => r.rcCancel, unit: 'lượt', none: 'chưa có quyền xem'}
  };
  // What the IAP figure of one day is made of; the parts add up to it.
  const PARTS = [['once', 'Mua một lần'], ['sub', 'Gói đăng ký mới'], ['renew', 'Gia hạn'], ['refund', 'Hoàn tiền'], ['unpaid', 'Bỏ khoản chưa trả']];
  let store = null, loading = false, loadedAt = 0, turn = 0, ownBusy = false, ownError = '';
  const CHARTS = [
    {after: 'dailyMetrics', id: 'rcTotal', title: 'Doanh thu mỗi ngày: quảng cáo + IAP', series: ['total', 'ads', 'iap']},
    {after: 'revMetrics', id: 'rcAds', title: 'Doanh thu quảng cáo mỗi ngày', series: ['ads']},
    {after: 'iapMetrics', id: 'rcIap', title: 'Doanh thu IAP mỗi ngày', series: ['iap']},
    ...['Total', 'Iap'].flatMap(x => [
      {beside: 'rc' + x, id: 'rcWatch' + x, title: 'Chờ thanh toán và hoàn tiền mỗi ngày', series: ['wait', 'refund'], watch: true},
      {beside: 'rc' + x, id: 'rcCancel' + x, title: 'Số lượt huỷ gói mỗi ngày', series: ['cancel'], watch: true, count: true}])
  ];
  const val = v => validNum(v) ? Number(v) : null;
  const add = (a, b) => validNum(a) && validNum(b) ? Number(a) + Number(b) : null;   // a missing part makes the total unknown, not smaller
  const money = v => v === null ? '—' : (Math.round(v * 100) / 100 || 0).toLocaleString('vi-VN', {style: 'currency', currency: 'USD', minimumFractionDigits: 2, maximumFractionDigits: 2});
  const text = (c, v) => c.count ? (v === null ? '—' : number(v) + ' lượt') : money(v);
  const sum = (rows, k) => { const v = rows.map(SERIES[k].get); return v.length && v.every(x => x !== null) ? v.reduce((a, b) => a + b, 0) : null; };
  const dm = d => d.slice(8, 10) + '/' + d.slice(5, 7);

  const css = document.createElement('style');
  // First rule: wide tables scroll in their own box instead of pushing the page, and these charts, past the screen edge.
  css.textContent = `main,.grid2>*{min-width:0}
.rc{margin-bottom:16px}.grid2>.rc{margin-bottom:0}.rc-keys{display:flex;flex-wrap:wrap;gap:10px 30px;margin:4px 0 12px}.rc-key span{display:flex;align-items:center;gap:7px;font-size:12px;color:#53667f}.rc-key i{width:14px;height:3px;border-radius:2px}
.rc-key b{display:block;font-size:20px;letter-spacing:-.4px;font-variant-numeric:tabular-nums}.rc-key small{color:#60718a;font-size:12px}
.rc-plot{position:relative;min-height:240px}.rc-plot svg{position:absolute;left:0;top:0;touch-action:pan-y;cursor:pointer}.rc-plot svg:focus-visible{outline:2px solid #2859d9;outline-offset:2px;border-radius:6px}.rc-plot text{font:12px system-ui,-apple-system,Segoe UI,sans-serif;fill:#5d718d;font-variant-numeric:tabular-nums}
.rc-tip{position:absolute;top:4px;z-index:5;background:#fff;border:1px solid #c7d8f0;border-radius:10px;box-shadow:0 10px 32px #142c4f2e;padding:10px 12px;font-size:12px;line-height:1.7;pointer-events:none;width:230px;max-width:100%;color:#172a45}.rc-tip.wide{width:460px}.rc-tip[hidden]{display:none}
.rc-tip div{display:flex;align-items:center;gap:7px}.rc-tip div b{margin-left:auto;font-variant-numeric:tabular-nums}.rc-tip i{width:12px;height:3px;border-radius:2px}.rc-tip .part{color:#60718a}.rc-tip .rc-cols{align-items:flex-start;flex-wrap:wrap;gap:0 26px}.rc-tip section{flex:1 1 180px;min-width:0}
.rc-notes{list-style:none;margin:12px 0 0;padding:0;font-size:12px;line-height:1.6;color:#53667f}.rc-notes li{padding-left:20px;position:relative}.rc-notes li+li{margin-top:4px}.rc-notes li:before{content:'✓';position:absolute;left:2px;color:#0a7d5f;font-weight:700}.rc-notes li.warn{color:#7a4a00}.rc-notes li.warn:before{content:'⚠';left:0;color:#b26a00}
.rc-own{font:inherit;font-weight:650;color:#2859d9;background:#fff;border:1px solid #c7d8f0;border-radius:8px;padding:3px 10px;margin-left:4px;cursor:pointer}.rc-own:hover{background:#eef4fd}.rc-own:focus-visible{outline:2px solid #2859d9;outline-offset:1px}.rc-own:disabled{opacity:.6;cursor:default}
.rc details{margin-top:10px;font-size:12px}.rc summary{cursor:pointer;color:#2859d9;font-weight:650}.rc details .tablewrap{max-height:320px;overflow:auto;margin-top:8px}.rc td.r,.rc th.r{text-align:right;font-variant-numeric:tabular-nums}`;
  document.head.appendChild(css);

  CHARTS.forEach(c => {
    const at = document.getElementById(c.after || c.beside); if (!at) return;
    let row = c.beside && document.getElementById(c.beside + 'More');
    if (c.beside && !row) { at.insertAdjacentHTML('afterend', `<div class="grid2" id="${c.beside}More"></div>`); row = document.getElementById(c.beside + 'More'); }
    const about = c.watch ? (c.count ? 'Đếm số lượt' : 'USD') + '. Chỉ để theo dõi, không cộng vào doanh thu. Rê chuột vào một ngày để xem chi tiết.' : 'USD, chia ngày theo giờ Việt Nam, theo kỳ báo cáo ở trên. Đoạn nét đứt là ngày tạm tính, số còn có thể thay đổi. Rê chuột vào một ngày để xem chi tiết.';
    (row || at).insertAdjacentHTML(row ? 'beforeend' : 'afterend', `<div class="panel rc" id="${c.id}"><h3>${c.title}</h3><p class="desc">${about}</p><div class="rc-keys"></div><div class="rc-plot"></div><ul class="rc-notes"></ul><details><summary>Xem số liệu từng ngày</summary><div class="tablewrap"></div></details></div>`);
    c.el = document.getElementById(c.id); c.plot = c.el.querySelector('.rc-plot'); c.width = 0;
    // Drawn at the real width, so also when its tab becomes visible or the window changes size.
    new ResizeObserver(() => { const w = c.plot.clientWidth; if (w && w !== c.width) draw(c); }).observe(c.plot);
  });

  function ticks(max, min, whole) {   // min is below 0 only on a day with more refunds than sales
    const size = max - min; if (!(size > 0)) return [0, 1];
    const p = 10 ** Math.floor(Math.log10(size / 4)), step = [1, 2, 2.5, 5, 10].map(x => x * p).find(x => x * 4 >= size * .999 && (!whole || Number.isInteger(x)));
    const out = []; for (let i = Math.floor(min / step + 1e-9); i <= Math.ceil(max / step - 1e-9); i++) out.push(i * step); return out;
  }

  function draw(c) {
    const W = c.width = c.plot.clientWidth, rows = c.rows || []; if (!W) return;
    if (!rows.length) { c.plot.innerHTML = empty('Chưa có dữ liệu doanh thu trong kỳ này'); return; }
    if (c.watch && c.series.every(k => rows.every(r => SERIES[k].get(r) === null))) { c.plot.innerHTML = empty(loading || !store ? 'Đang tải…' : 'Chưa có số liệu cho app này, xem ghi chú bên dưới'); return; }
    const day = r => Date.parse(r.report_date + 'T12:00:00Z') / 864e5, d0 = day(rows[0]), span = Math.max(1, day(rows[rows.length - 1]) - d0);
    const all = rows.flatMap(r => c.series.map(k => SERIES[k].get(r) ?? 0)), t = ticks(Math.max(0, ...all), Math.min(0, ...all), c.count), top = t[t.length - 1], low = t[0], label = v => v.toLocaleString('vi-VN', {maximumFractionDigits: 3});
    const L = Math.max(34, label(top).length * 7 + 14, ...t.map(v => label(v).length * 7 + 14)), R = W - 14, T = 12, B = 208;
    const x = r => rows.length === 1 ? (L + R) / 2 : L + (day(r) - d0) / span * (R - L), y = v => B - (v - low) / (top - low) * (B - T);
    const line = k => {
      const g = SERIES[k].get; let solid = '', dash = '', last = null;
      rows.forEach((r, i) => {
        const v = g(r); if (v === null) return; last = r;
        const p = rows[i - 1], pv = p ? g(p) : null; if (pv === null || day(r) - day(p) !== 1) { if (!rows[i + 1] || day(rows[i + 1]) - day(r) !== 1) solid += `M${x(r)},${y(v)}h.01`; return; }   // never bridge a missing day
        const s = `M${x(p).toFixed(1)},${y(pv).toFixed(1)}L${x(r).toFixed(1)},${y(v).toFixed(1)}`; if (r.data_status === 'PROVISIONAL') dash += s; else solid += s;
      });
      const a = `fill="none" stroke="${COLOR[k]}" stroke-width="${k === 'total' ? 2.5 : 2}" stroke-linecap="round"`;
      return `<path d="${solid || 'M0,0'}" ${a}/><path d="${dash || 'M0,0'}" ${a} stroke-dasharray="2 5"/>` + (last ? `<circle cx="${x(last)}" cy="${y(g(last))}" r="4" fill="${COLOR[k]}" stroke="#fff" stroke-width="2"/>` : '');
    };
    const every = Math.max(1, Math.ceil(rows.length / Math.max(2, Math.floor((R - L) / 70))));
    c.plot.innerHTML = `<svg width="${W}" height="236" tabindex="0" role="img" aria-label="${esc(c.title)}. Dùng phím mũi tên trái, phải để xem từng ngày.">` +
      t.map(v => `<line x1="${L}" x2="${R}" y1="${y(v)}" y2="${y(v)}" stroke="${v ? '#e6edf7' : '#a9b9cd'}"/><text x="${L - 8}" y="${y(v) + 4}" text-anchor="end">${label(v)}</text>`).join('') +
      rows.map((r, i) => i % every === 0 ? `<text x="${x(r)}" y="229" text-anchor="${i === 0 && rows.length > 1 ? 'start' : x(r) > R - 16 ? 'end' : 'middle'}">${dm(r.report_date)}</text>` : '').join('') +
      `<line class="rc-cross" y1="${T}" y2="${B}" stroke="#8aa0bd" visibility="hidden"/>` + [...c.series].reverse().map(line).join('') + `<g class="rc-dots"></g></svg><div class="rc-tip${c.series.includes('iap') ? ' wide' : ''}" hidden></div>`;
    const svg = c.plot.querySelector('svg'), tip = c.plot.querySelector('.rc-tip'), cross = svg.querySelector('.rc-cross'), dots = svg.querySelector('.rc-dots');
    const show = i => {
      const r = rows[i], px = x(r);
      cross.setAttribute('x1', px); cross.setAttribute('x2', px); cross.setAttribute('visibility', 'visible');
      dots.innerHTML = c.series.map(k => { const v = SERIES[k].get(r); return v === null ? '' : `<circle cx="${px}" cy="${y(v)}" r="4.5" fill="${COLOR[k]}" stroke="#fff" stroke-width="2"/>`; }).join('');
      tip.innerHTML = `<strong>${esc(fmtDate(r.report_date))}</strong>${r.data_status === 'PROVISIONAL' ? ' · tạm tính' : ''}<div class="rc-cols"><section>` + c.series.map(k => `<div><i style="background:${COLOR[k]}"></i>${SERIES[k].label}${SERIES[k].n && SERIES[k].n(r) ? ` (${number(SERIES[k].n(r))} ${SERIES[k].unit})` : ''}<b>${text(c, SERIES[k].get(r))}</b></div>`).join('') +
        (c.series.includes('iap') ? '</section><section><div class="part">IAP gồm:</div>' + PARTS.filter(([k]) => k === 'once' || k === 'sub' || r.rcParts[k]).map(([k, name]) => `<div class="part">${name}<b>${money(r.rcParts[k])}</b></div>`).join('') : '') + '</section></div>';
    };
    chartHover(svg, tip, rows.map(x), show, () => { cross.setAttribute('visibility', 'hidden'); dots.innerHTML = ''; });   // chartHover: in the page itself, shared by all charts
  }

  /* Viewer's own Google Analytics access, for apps whose dashboard account has none. Asked only on a click; the access token
     stays in this tab (at most 1 hour) and goes only to Google. The daily figures are kept in this browser until sign-out. */
  const EVENTS = {app_store_subscription_renew: 'renew', app_store_subscription_convert: 'renew', app_store_refund: 'refund', app_store_subscription_cancel: 'cancel'};
  const read = (box, key) => { try { return JSON.parse(box.getItem(key)) || {}; } catch { return {}; } };
  const keep = (box, key, v) => { try { box.setItem(key, JSON.stringify(v)); } catch { /* private mode */ } };
  const email = () => (document.getElementById('accountLabel')?.textContent || '').trim().toLowerCase();
  const vnDate = ms => new Date(ms + 252e5).toISOString().slice(0, 10);
  window.forgetAnalytics = () => { try { localStorage.removeItem('ga'); sessionStorage.removeItem('gaToken'); } catch { /* private mode */ } ownError = ''; };

  function own() {
    const x = store?.property && read(localStorage, 'ga')[store.property];
    return x && x.email && x.email === email() ? {status: x.partial ? 'partial' : 'ok', rows: x.rows, own: x.at} : null;
  }
  const analytics = () => { const s = store?.analytics; return s && (s.status === 'ok' || s.status === 'partial') ? s : own() || s; };

  function clock(zone) {   // 'YYYYMMDDHH' in the property's time zone -> Vietnam day
    const f = new Intl.DateTimeFormat('en-US', {timeZone: zone, hourCycle: 'h23', year: 'numeric', month: 'numeric', day: 'numeric', hour: 'numeric'}), seen = {};
    const local = ms => { const p = Object.fromEntries(f.formatToParts(ms).map(x => [x.type, +x.value])); return Date.UTC(p.year, p.month - 1, p.day, p.hour); };
    return h => seen[h] ||= (() => { const want = Date.UTC(+h.slice(0, 4), h.slice(4, 6) - 1, +h.slice(6, 8), +h.slice(8, 10)); let t = want - (local(want) - want); t -= local(t) - want; return vnDate(t); })();
  }
  function parse(body) {
    const m = body.metadata || {}, day = clock(m.timeZone || 'UTC'), days = {};
    if ((m.currencyCode || 'USD') !== 'USD' || (body.rowCount || 0) > 100000) throw Error('Google Analytics trả về dữ liệu không dùng được.');
    (body.rows || []).forEach(r => {
      const [h, e] = r.dimensionValues.map(v => v.value), [count, gross, refund] = r.metricValues.map(v => Number(v.value)), kind = EVENTS[e], k = day(h);
      const d = days[k] ||= {report_date: k, renew_usd: 0, renew_n: 0, refund_usd: 0, refund_n: 0, cancel_n: 0};
      d[kind + '_n'] += count; if (kind === 'renew') d.renew_usd += gross; else if (kind === 'refund') d.refund_usd += Math.abs(refund);
    });
    return {partial: !!(m.dataLossFromOtherRow || m.subjectToThresholding), rows: Object.keys(days).sort().map(k => days[k])};
  }
  window.revenueChartsParse = parse;

  async function readOwn(ask) {
    if (ownBusy || !store?.property) return;
    const who = email(), property = store.property, saved = read(sessionStorage, 'gaToken'); let token = saved.email === who && saved.until > Date.now() ? saved.token : null;
    if (!token && !ask) return;
    ownBusy = true; ownError = '';
    try {
      if (!token) { token = await window.VMGoogleToken(); keep(sessionStorage, 'gaToken', {email: who, token, until: Date.now() + 33e5}); }
      window.renderRevenueCharts();
      const res = await fetch('https://analyticsdata.googleapis.com/v1beta/properties/' + property + ':runReport', {method: 'POST', headers: {Authorization: 'Bearer ' + token, 'Content-Type': 'application/json'}, body: JSON.stringify({
        dateRanges: [{startDate: '365daysAgo', endDate: 'today'}], currencyCode: 'USD', limit: 100000, dimensions: [{name: 'dateHour'}, {name: 'eventName'}],
        metrics: [{name: 'eventCount'}, {name: 'grossPurchaseRevenue'}, {name: 'refundAmount'}], dimensionFilter: {filter: {fieldName: 'eventName', inListFilter: {values: Object.keys(EVENTS)}}}})});
      const body = await res.json();
      if (!res.ok) {
        if (res.status === 401 || res.status === 403) sessionStorage.removeItem('gaToken');
        throw Error(/scope/i.test(body.error?.message) ? 'Bạn chưa tick ô cho phép xem Google Analytics. Bấm lại và tick ô đó.' : res.status === 403 ? 'Tài khoản ' + who + ' không có quyền xem Google Analytics của app này.' : 'Google Analytics chưa trả lời được. Thử lại sau ít phút.');
      }
      if (email() !== who) return;
      keep(localStorage, 'ga', {...read(localStorage, 'ga'), [property]: {email: who, at: Date.now(), ...parse(body)}});
    } catch (e) {
      ownError = {'auth/popup-closed-by-user': 'Cửa sổ đã đóng trước khi cấp quyền.', 'auth/cancelled-popup-request': 'Cửa sổ đã đóng trước khi cấp quyền.', 'auth/popup-blocked': 'Trình duyệt chặn cửa sổ bật lên. Cho phép rồi bấm lại.', 'auth/user-mismatch': 'Hãy chọn đúng tài khoản đang đăng nhập dashboard.'}[e.code] || (e.code ? 'Google chưa cấp quyền. Thử lại sau ít phút.' : e.message);
    } finally { ownBusy = false; window.renderRevenueCharts(); }
  }
  document.addEventListener('click', e => { if (e.target.closest?.('.rc-own')) readOwn(true); });
  const button = label => window.VMGoogleToken ? ` <button type="button" class="rc-own"${ownBusy ? ' disabled' : ''}>${ownBusy ? 'Đang đọc…' : label}</button>` : '';
  const offer = () => ` Nếu tài khoản Google của bạn xem được Google Analytics của app này:${button('Lấy bằng tài khoản của tôi')}` + (ownError ? ` <b>${esc(ownError)}</b>` : '');

  const usable = s => s && (s.status === 'ok' || s.status === 'partial');
  function merge(rows) {
    const source = analytics(), byDay = s => Object.fromEntries((s?.rows || []).map(x => [x.report_date, x])), ga = byDay(source), un = byDay(store?.pending), wt = byDay(store?.waiting), hasWait = store?.waiting?.status === 'ok';
    return rows.map(r => {
      const hasGa = usable(source) && (!source.own || r.report_date <= vnDate(source.own));   // days after the viewer's last reading are unknown, not zero
      const g = ga[r.report_date] || {}, u = un[r.report_date] || {}, w = wt[r.report_date] || {}, parts = {once: val(r.iap_one_time_purchase_usd), sub: val(r.iap_subscription_purchase_usd),
        renew: hasGa ? g.renew_usd || 0 : null, refund: hasGa ? -(g.refund_usd || 0) : null, unpaid: store?.pending?.status === 'ok' ? -(u.usd || 0) : null};
      const iap = val(r.iap_revenue_usd);
      return {...r, rcParts: parts, rcCancel: hasGa ? g.cancel_n || 0 : null, rcRefund: hasGa ? g.refund_usd || 0 : null, rcRefundN: g.refund_n || 0,
        rcWait: hasWait ? w.usd || 0 : null, rcWaitN: w.n || 0, rcWaitEst: w.est_usd || 0, rcWaitNoPrice: w.no_price_n || 0, rcUnpaidN: u.n || 0, rcAds: store?.adsFromAdmob ? g.admob_usd || 0 : r.ad_revenue_usd,
        rcIap: iap === null ? null : iap + (parts.renew || 0) + (parts.refund || 0) + (parts.unpaid || 0)};
    });
  }

  function notes(c, rows) {
    const out = [], ok = t => out.push(`<li>${t}</li>`), warn = t => out.push(`<li class="warn">${t}</li>`), total = k => rows.reduce((a, r) => a + (r.rcParts[k] || 0), 0), n = k => rows.reduce((a, r) => a + r[k], 0);
    if (!store) return loading ? '<li>Đang tải gia hạn và hoàn tiền…</li>' : '';
    const ga = analytics() || {}, un = store.pending || {}, last = rows[rows.length - 1].report_date;
    const by = ga.own ? ` (đọc bằng tài khoản của bạn lúc ${new Date(ga.own).toLocaleString('vi-VN', {timeZone: 'Asia/Ho_Chi_Minh', hour: '2-digit', minute: '2-digit', day: '2-digit', month: '2-digit'})}).${button('Cập nhật')}${ownError ? ` <b>${esc(ownError)}</b>` : ''}` : '.';
    if (ga.own && last > vnDate(ga.own)) warn(`Số từ Google Analytics mới có đến ${esc(fmtDate(vnDate(ga.own)))}. Bấm Cập nhật để lấy các ngày sau.`);
    if (c.count) {
      if (usable(ga)) ok('Khách tắt gia hạn trên Google Play. Tiền đã trả không mất, nhưng kỳ sau sẽ không thu nữa. Theo Google Analytics' + by);
      else warn(ga.status === 'no_access' ? 'Chưa có số huỷ gói: email hệ thống của dashboard chưa được thêm vào Google Analytics của app này.' + offer() : 'Chưa đọc được Google Analytics. Hệ thống sẽ tự thử lại.');
      return out.join('');
    }
    if (c.watch) {
      if (store.waiting?.status !== 'ok') warn('Chưa đọc được các đơn chờ thanh toán. Hệ thống sẽ tự thử lại.');
      else {
        ok('Chờ thanh toán: khách chọn trả sau và chưa thấy trả, tính vào ngày đặt. Khi khách trả xong, khoản này chuyển sang doanh thu IAP.');
        if (n('rcWaitEst')) warn(`${money(n('rcWaitEst'))} là ước tính theo giá trung bình của gói, vì app không ghi giá của các đơn này.`);
        if (n('rcWaitNoPrice')) warn(`${number(n('rcWaitNoPrice'))} đơn chưa tính được tiền vì gói này chưa ai mua xong.`);
      }
      if (usable(ga)) ok('Hoàn tiền: tính vào ngày hoàn, đã trừ khỏi doanh thu IAP. Theo Google Analytics' + by);
      else warn(ga.status === 'no_access' ? 'Chưa có đường hoàn tiền: email hệ thống của dashboard chưa được thêm vào Google Analytics của app này.' + offer() : 'Chưa đọc được hoàn tiền từ Google Analytics. Hệ thống sẽ tự thử lại.');
      return out.join('');
    }
    if (c.series.includes('iap')) {
      if (usable(ga)) ok(`Đã cộng gia hạn (${money(total('renew'))}) và trừ hoàn tiền (${money(Math.abs(total('refund')))}), theo Google Analytics${by}`);
      else if (ga.status === 'no_access') warn('Mới chỉ có tiền mua mới: <b>chưa cộng gia hạn, chưa trừ hoàn tiền</b>. Dashboard đọc số bằng một email hệ thống riêng, và email đó chưa được thêm vào Google Analytics của app này.' + offer());
      else warn('Chưa đọc được gia hạn và hoàn tiền, đang hiện tiền mua mới. Hệ thống sẽ tự thử lại.');
      if (un.status !== 'ok') warn('Chưa kiểm tra được giao dịch chờ thanh toán, nên số IAP có thể gồm cả khoản khách chưa trả.');
      else if (n('rcUnpaidN')) ok(`Đã loại ${number(n('rcUnpaidN'))} giao dịch chờ thanh toán (${money(Math.abs(total('unpaid')))}): Firebase đã ghi là doanh thu dù khách chưa trả. Các ô số và bảng khác vẫn tính khoản này.`);
      ok('Giá khách trả, chưa trừ phí Google Play.');
    }
    if (c.series.includes('ads') && store.adsFromAdmob) ok('Tiền quảng cáo do AdMob báo cho Google Analytics, vì app bản mới không tự gửi số này. Các ô số khác tính theo app gửi nên thấp hơn.');
    else if (c.series.includes('ads')) ok('Tiền quảng cáo do app ghi nhận lúc hiển thị. Số chốt cuối cùng là số của mạng quảng cáo.');
    if (ga.status === 'partial') warn('Google Analytics báo số liệu bị rút gọn, có thể thiếu một phần nhỏ.');
    if (ga.stale || un.stale) warn('Đang dùng bản đã lưu gần nhất vì nguồn chưa trả lời.');
    return out.join('');
  }

  function load() {
    if (loading || !window.VMFetch || Date.now() - loadedAt < 9e5) return;
    const mine = ++turn; loading = true;
    window.VMFetch('/api/store-revenue').catch(() => ({analytics: {status: 'error'}, pending: {status: 'error'}, waiting: {status: 'error'}, failed: true})).then(d => {
      if (mine !== turn) return;   // signed out or another account meanwhile
      loading = false; loadedAt = d.failed ? Date.now() - 84e4 : Date.now(); if (!d.failed || !store) store = d;   // after a failure try again in a minute
      window.renderRevenueCharts();
      const mineAt = own()?.own || 0; if (store.analytics?.status === 'no_access' && Date.now() - mineAt > 36e5) readOwn(false);   // still allowed in this tab: refresh without asking
    });
  }

  window.renderRevenueCharts = function () {
    if (!(db.bi_kpi || []).length) { store = null; loading = false; loadedAt = 0; turn++; } else load();
    const r = computeDateRange(), rows = merge((db.bi_kpi || []).length ? r.validRows : []), prev = merge(r.prevRows || []);
    CHARTS.forEach(c => {
      if (!c.el) return;
      c.rows = rows;
      // Compare only two complete periods of the same length.
      const same = rows.length === r.expectedDays && prev.length === r.expectedDays;
      c.el.querySelector('.rc-keys').innerHTML = !rows.length ? '' : c.series.map(k => {
        if (c.watch) {
          const s = SERIES[k], known = rows.filter(r => s.get(r) !== null), v = known.length ? sum(known, k) : null, many = s.n && v !== null ? rows.reduce((a, r) => a + s.n(r), 0) : null;
          return `<div class="rc-key"><span><i style="background:${COLOR[k]}"></i>${s.label}, ${rows.length} ngày</span><b>${text(c, v)}</b><small>${v === null ? (store ? s.none : '') : many === null ? '' : number(many) + ' ' + s.unit}</small></div>`;
        }
        const now = sum(rows, k), old = same ? sum(prev, k) : null, d = now !== null && old ? (now - old) / old * 100 : null;
        return `<div class="rc-key"><span><i style="background:${COLOR[k]}"></i>${SERIES[k].label}, ${rows.length} ngày</span><b>${money(now)}</b><small>${now === null ? '' : 'TB ' + money(now / rows.length) + '/ngày'}${d === null ? '' : ` · ${d > 0 ? '+' : ''}${d.toLocaleString('vi-VN', {maximumFractionDigits: 1})}% so với ${r.expectedDays} ngày trước đó`}</small></div>`;
      }).join('');
      const iap = c.series.includes('iap'), cell = v => `<td class="r">${text(c, v)}</td>`;
      c.el.querySelector('.rc-notes').innerHTML = rows.length ? notes(c, rows) : '';
      c.el.querySelector('.tablewrap').innerHTML = !rows.length ? '' : `<table><thead><tr><th>Ngày</th><th>Trạng thái</th>${c.series.map(k => `<th class="r">${SERIES[k].label}</th>`).join('')}${iap ? PARTS.map(p => `<th class="r">${p[1]}</th>`).join('') : ''}</tr></thead><tbody>` +
        rows.slice().reverse().map(x => `<tr><td>${esc(fmtDate(x.report_date))}</td><td>${x.data_status === 'PROVISIONAL' ? 'Tạm tính' : 'Đã chốt'}</td>${c.series.map(k => cell(SERIES[k].get(x))).join('')}${iap ? PARTS.map(p => cell(x.rcParts[p[0]])).join('') : ''}</tr>`).join('') + '</tbody></table>';
      draw(c);
    });
  };
  window.renderRevenueCharts();
})();
