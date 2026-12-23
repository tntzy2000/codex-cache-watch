'use strict';
const $ = id => document.getElementById(id);
const fmt = n => n == null ? '—' : n.toLocaleString('en-US');
const pct = (r, i) => i ? ((100 * r / i).toFixed(2) + '%') : '—';
const ts = x => x ? new Date(x).toLocaleString('sv-SE', { hour12: false }).slice(5) : '—';
const esc = x => String(x ?? '—').replace(/[&<>"']/g, y => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[y]));
const table = (cols, rows) => rows.length ? '<table><thead><tr>' + cols.map(v => '<th>' + v + '</th>').join('') + '</tr></thead><tbody>' + rows.map(row => '<tr>' + row.map(v => '<td>' + v + '</td>').join('') + '</tr>').join('') + '</tbody></table>' : '<div class="empty">当前区间暂无有效用量回执</div>';
const role = s => ({ user: '主会话', subagent: '子任务', agent_created_thread: '独立任务', guardian_review: '自动审核', automation: '自动化' }[s] || '其他');
const ref = v => '<button data-ref="' + esc(v) + '">' + esc(v) + '</button> <small>' + role(data?.threads.find(z => z.ref === v)?.source) + '</small>';
const fill = (id, a, b) => { let s = $(id), prev = s.value; s.replaceChildren(new Option(b, ''), ...a.map(([text, val]) => new Option(text, val))); s.value = prev; s.value = s.value || ''; };
let page = 0, sel = /^#t=([0-9a-f]{12})$/.exec(location.hash)?.[1] || '', data = null, version = 0;
if (sel)
    $('hours').value = '336';
async function req(path, post = false) { let q = await fetch('/api/' + path, post ? { method: 'POST', headers: { 'X-Cache-Watch': 'local' } } : {}); if (!q.ok)
    throw Error(q.status === 400 ? '会话或书签不在保留区间内，请清除筛选。' : '无法读取本机服务，请检查运行状态。'); return q.json(); }
function draw() {
    let q = data?.points || [], el = $('chart'), w = el.clientWidth, h = el.clientHeight, dpr = window.devicePixelRatio || 1;
    el.width = w * dpr;
    el.height = h * dpr;
    let ctx = el.getContext('2d');
    ctx.scale(dpr, dpr);
    ctx.font = '12px -apple-system,sans-serif';
    ctx.fillStyle = '#65737a';
    if (!q.length) {
        ctx.fillText('此处将展示逐笔输入与读取', 20, 90);
        return;
    }
    let mx = Math.max(1000, Math.ceil(Math.max(...q.map(x => x.i)) / 10000) * 10000), x = j => 47 + (j + .5) * (w - 51) / q.length, y = v => h - 24 - v / mx * (h - 42);
    for (let i = 0; i <= 4; i++) {
        let a = mx * i / 4;
        ctx.fillText((a / 1000) + 'k', 0, y(a) + 4);
        ctx.beginPath();
        ctx.moveTo(45, y(a));
        ctx.lineTo(w, y(a));
        ctx.strokeStyle = '#e0e6e2';
        ctx.stroke();
    }
    let line = (key, color) => { ctx.strokeStyle = color; ctx.lineWidth = 1.8; ctx.beginPath(); q.forEach((p, j) => { if (j === 0)
        ctx.moveTo(x(j), y(p[key]));
    else
        ctx.lineTo(x(j), y(p[key])); }); ctx.stroke(); if (q.length === 1) {
        ctx.beginPath();
        ctx.arc(x(0), y(q[0][key]), 3, 0, 7);
        ctx.stroke();
    } };
    q.forEach((p, j) => { ctx.fillStyle = '#f1bc73'; let bar = Math.max(1, (w - 51) / q.length * .72); ctx.fillRect(x(j) - bar / 2, y(p.i), bar, y(p.r) - y(p.i)); });
    if (new Set(q.map(v => v.ref)).size === 1) {
        line('i', '#375883');
        line('r', '#087969');
    }
    else {
        q.forEach((p, j) => {
            for (const [k, color] of [['i', '#375883'], ['r', '#087969']]) {
                ctx.fillStyle = color;
                ctx.beginPath();
                ctx.arc(x(j), y(p[k]), Math.max(1.25, Math.min(3, w / q.length * .35)), 0, 2 * Math.PI);
                ctx.fill();
            }
        });
    }
    ctx.fillStyle = '#65737a';
    ctx.fillText(ts(q[0].t), 45, h - 3);
    if (w > 300)
        ctx.fillText(ts(q.at(-1).t), w - 100, h - 3);
    el.onpointermove = e => { let i = Math.floor((e.offsetX - 47) / (w - 51) * q.length), p = q[i]; if (p)
        $('pointHint').textContent = ts(p.t) + ' · ' + fmt(p.i) + ' 输入 / ' + fmt(p.r) + ' 读取 · ' + pct(p.r, p.i); };
}
function render(v) {
    let s = v.s, h = v.h, k = h.status || 'stale';
    $('health').textContent = ({ ok: '采集正常', stale: '心跳过期', error: '读取异常', backlog: '正在补读', idle: '空闲 · 采集正常' })[k] || '待核';
    $('health').className = 'badge ' + (['ok', 'idle'].includes(k) ? '' : 'warn');
    $('fresh').textContent = '采集心跳 ' + ts(h.last_success_ms) + ' · 最近响应 ' + ts(h.last_event_ms) + ' 本地时间';
    $('mode').textContent = v.demo ? 'CACHE WATCH · 合成演示' : 'CACHE WATCH · 本机日志';
    $('hint').textContent = (v.demo ? '合成数据，退出后清除。示例省略写入字段，每笔标为未知。' : !v.responses ? '尚无有效用量。用 probe 检查日志格式与字段，确认有近期响应。' : '已保存 ' + fmt(v.responses) + ' 笔响应。') + ' 质量标记 ' + fmt(v.quality_total) + ' · ' + (v.metrics ? '已启用本地指标文件' : '指标导出关闭');
    if (!v.responses && k === 'idle') {
        $('health').textContent = '尚无有效样本';
        $('health').className = 'badge warn';
    }
    $('open').hidden = v.demo;
    $('slack').textContent = !v.slack ? '私信关闭 · 仅在本机显示' : !v.activated ? '回填中 · 不推送' : v.slack_blocked ? '指定账号私信暂缓 · 后台退避中' : v.delivery_unknown ? '私信有 ' + v.delivery_unknown + ' 条回执未知，已停止重发' : '已启用指定账号私信 · C 类仅待核';
    const measured = n => s.n ? fmt(n) : '—';
    $('cards').innerHTML = [['加权命中率', pct(s.r, s.i), fmt(s.n) + ' 笔响应'], ['输入', measured(s.i), '输出 ' + measured(s.o)], ['缓存读取', measured(s.r), '写入 ' + (s.n && s.n === s.known ? fmt(s.w) : '未知')], ['未从缓存读取', measured(s.i - s.r), '含新内容 · 无金额折算']].map(([a, b, c]) => '<div class="stat"><small>' + a + '</small><b>' + b + '</b><small>' + c + '</small></div>').join('');
    let opt = v.threads.map(q => [role(q.source) + ' · ' + q.ref + ' · ' + ts(q.last).slice(0, 11) + ' · ' + fmt(q.n) + ' 笔', q.ref]);
    if (sel && !opt.some(o => o[1] === sel))
        opt.unshift([sel, sel]);
    fill('thread', opt, '全部会话');
    $('thread').value = sel;
    $('open').disabled = $('family').disabled = !sel;
    for (let id of ['start', 'end'])
        fill(id, v.marks.map(ms => [ts(ms), ms]), id === 'start' ? '按时间范围' : '现在');
    $('events').innerHTML = v.episodes.map(e => '<div class="incident"><span class="badge ' + (e.closed_ms ? '' : 'warn') + '">' + e.rule + ' · ' + (e.closed_ms ? '已恢复' : e.rule === 'C' ? '待核' : '持续异常') + '</span> ' + ref(e.ref) + '<br><small>' + ts(e.opened_ms) + '  ·  ' + pct(e.read, e.inp) + ' · 未读 ' + fmt(e.inp - e.read) + '<br>' + esc(e.model) + ' · ' + (e.sent === 'sent' ? '私信已发' : e.sent === 'unknown' ? '投递未知' : e.sent === 'retry' ? '稍后重试' : (v.slack && e.notify) ? '待核对' : '静默') + (e.recovered === 'sent' ? ' · 已发恢复' : '') + '</small></div>').join('') || '<div class="empty">没有记录到持续异常</div>';
    $('turns').innerHTML = table(['会话', '最近响应', '状态', '笔数', '输入', '命中率', '未读', '输出'], v.turns.map(r => [ref(r.ref), ts(r.last), r.ended === 'task_complete' ? '已完成' : r.ended ? '已中断' : v.t - r.last >= 1800000 ? '空闲暂结' : '未见结束', fmt(r.n), fmt(r.i), pct(r.r, r.i), fmt(r.i - r.r), fmt(r.o)]));
    $('detail').innerHTML = table(['会话', '时间', '模型', '输入', '读取', '命中率', '写入', '未读', '状态'], v.points.slice().reverse().map(r => [ref(r.ref), ts(r.t), esc(r.model), fmt(r.i), fmt(r.r), pct(r.r, r.i), fmt(r.w), fmt(r.i - r.r), esc(r.boundary || (r.warm ? '预热' : '连续'))]));
    $('older').disabled = (page + 1) * 180 >= s.n;
    $('newer').disabled = page === 0;
    $('pointHint').textContent = '第 ' + (page + 1) + ' 页 · ' + v.points.length + ' 笔 · ' + (sel ? $('family').checked ? '含同会话子任务' : '该线程独占' : '所有线程按时间交错，多线程分点显示');
    draw();
}
async function refresh(reset = false) {
    let id = ++version;
    if (reset)
        page = 0;
    let a = new URLSearchParams({ hours: $('hours').value, thread: sel, page, family: $('family').checked ? '1' : '0' });
    for (let k of ['start', 'end'])
        if ($(k).value)
            a.set(k, $(k).value);
    try {
        let v = await req('view?' + a);
        if (id !== version)
            return;
        $('err').textContent = '';
        data = v;
        render(v);
    }
    catch (e) {
        if (id === version) {
            $('err').textContent = e.message + ' 以下保留上次成功结果。';
            $('health').textContent = '待核';
            $('health').className = 'badge warn';
        }
    }
}
function choose(t) { sel = t; $('family').checked = false; history.replaceState(null, '', sel ? '#t=' + t : '/'); refresh(true); }
$('thread').onchange = e => choose(e.target.value);
document.addEventListener('click', e => { if (e.target.dataset.ref) {
    choose(e.target.dataset.ref);
    window.scrollTo(0, 0);
} });
$('hours').onchange = () => { $('start').value = $('end').value = ''; refresh(true); };
for (let k of ['family', 'start', 'end'])
    $(k).onchange = () => refresh(true);
$('clear').onclick = () => { $('start').value = $('end').value = ''; $('hours').value = '24'; choose(''); };
$('older').onclick = () => { page++; refresh(); };
$('newer').onclick = () => { page = Math.max(0, page - 1); refresh(); };
$('refresh').onclick = () => refresh();
$('open').onclick = async () => { try {
    let o = await req('open?thread=' + sel, true);
    location.href = o.url;
}
catch (e) {
    $('err').textContent = e.message;
} };
$('mark').onclick = async () => { try {
    let o = await req('mark', true);
    $('feedback').textContent = '已保存 ' + ts(o.ms);
    await refresh();
}
catch (e) {
    $('err').textContent = e.message;
} };
window.addEventListener('resize', draw);
window.addEventListener('hashchange', () => choose(/^#t=([0-9a-f]{12})$/.exec(location.hash)?.[1] || ''));
refresh();
setInterval(() => { if (!document.hidden)
    refresh(); }, 10000);
