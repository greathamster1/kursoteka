const $ = s => document.querySelector(s);
const esc = v => String(v ?? "").replace(/[&<>"']/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const num = v => Math.round(v || 0).toLocaleString("uk-UA");
const price = v => v ? `${v.toFixed(2).replace(".", ",")} $` : "Безкоштовно";
const plural = (n, one, few, many) => { const a = n % 10, b = n % 100; return `${num(n)} ${a === 1 && b !== 11 ? one : a > 1 && a < 5 && (b < 12 || b > 14) ? few : many}`; };
const LEVEL = { Beginner: "початковий рівень", Intermediate: "середній рівень", Advanced: "поглиблений рівень" };
const LANG = { uk: "українською", en: "англійською", pl: "польською" };
const COLOR = { node1: "var(--n1)", node2: "var(--n2)", node3: "var(--n3)", search: "#6a7a94", graph: "#6a7a94" };
const api = async (url, method = "GET", body) => {
  const r = await fetch(url, { method, headers: { "Content-Type": "application/json" }, body: body && JSON.stringify(body) });
  const data = await r.json().catch(() => ({}));
  if (!r.ok) throw new Error(data.detail || `Помилка ${r.status}`);
  return data;
};

/* ---------- сторінки ---------- */
function route() {
  const asked = location.hash.slice(2), id = ["catalog", "paths", "system"].includes(asked) ? asked : "catalog";
  document.querySelectorAll(".view").forEach(v => v.hidden = v.id !== id);
  document.querySelectorAll("nav a").forEach(a => a.classList.toggle("on", a.hash === `#/${id}`));
  scrollTo(0, 0);
}
addEventListener("hashchange", route);

/* ---------- каталог ---------- */
let pageNo = 0, ticket = 0;
async function search() {
  const mine = ++ticket, p = new URLSearchParams({ q: $("#q").value.trim(), page: pageNo });
  for (const [k, v] of new FormData($("#filters"))) if (v !== "") p.set(k, v);
  if ($("#sort").value) p.set("sort", $("#sort").value);
  let d;
  try { d = await api(`/api/search?${p}`); } catch (e) { $("#summary").textContent = `Пошук не відповідає: ${e.message}`; return; }
  if (mine !== ticket) return;
  const pages = Math.ceil(d.total / 12);
  $("#summary").innerHTML = `<b>${plural(d.total, "курс", "курси", "курсів")}${d.capped ? " або більше" : ""}</b>, ${plural(pages, "сторінка", "сторінки", "сторінок")}. Відповідь за ${String(d.ms).replace(".", ",")} мс, джерело: ${esc(d.source)}`;
  $("#sort").options[0].textContent = `Автоматично: ${$(`#sort option[value=${d.sort}]`)?.textContent.toLowerCase() ?? ""}`;
  const note = [d.notice, d.lost_shards?.length && `Недоступні шарди: ${d.lost_shards.map(x => x + 1).join(", ")}. Показано лише частину курсів.`].filter(Boolean).join(" ");
  $("#notice").hidden = !note; $("#notice").textContent = note;
  $("#items").innerHTML = d.items.map(c => `<li>
    <h3><button data-course="${esc(c.course_id)}">${c.title_html ?? esc(c.title)}</button></h3><span class="price num">${price(c.price_usd)}</span>
    <p class="meta">${esc(c.instructor.name)}, ${LEVEL[c.level]}, ${c.duration_hours} год, ${LANG[c.language]}. Рейтинг ${c.rating.toFixed(1).replace(".", ",")}</p>
    ${(c.snippets || []).map(s => `<p class="snip">${s}</p>`).join("")}</li>`).join("")
    || (d.notice ? "" : "<li><p>За цими умовами курсів немає. Послабте фільтри або змініть запит.</p></li>");
  $("#pager").innerHTML = pages > 1 ? `<button data-go="-1" ${pageNo ? "" : "disabled"}>Попередня</button><span class="num">${num(pageNo + 1)} з ${num(pages)}</span><button data-go="1" ${pageNo + 1 < Math.min(pages, 500) ? "" : "disabled"}>Наступна</button>` : "";
}
let timer; const later = () => { pageNo = 0; clearTimeout(timer); timer = setTimeout(search, 250); };
$("#searchform").onsubmit = e => { e.preventDefault(); pageNo = 0; search(); };
$("#filters").oninput = later;
$("#filters").onreset = () => setTimeout(later);
$("#sort").onchange = later;

/* ---------- картка курсу, викладач ---------- */
const dialog = $("#course"), body = $("#coursebody");
dialog.onclick = e => { if (e.target === dialog) dialog.close(); };
async function openCourse(id) {
  let c;
  try { c = await api(`/api/courses/${id}`); } catch (e) { body.innerHTML = `<header><h2>${esc(e.message)}</h2><button data-close>Закрити</button></header>`; return dialog.showModal(); }
  const n = c.served_by.slice(-1);
  body.innerHTML = `<header><h2>${esc(c.title)}</h2><button data-close>Закрити</button></header>
    <div class="facts"><div><small>Викладач</small><button class="quiet" data-person="${c.instructor.id}">${esc(c.instructor.name)}</button></div>
      <div><small>Платформа</small>${esc(c.platform.name)}</div><div><small>Рік</small>${c.published_year}</div>
      <div><small>Рівень</small>${LEVEL[c.level]}</div><div><small>Тривалість</small>${c.duration_hours} год</div><div><small>Студентів</small>${num(c.students_count)}</div></div>
    <p>${esc(c.description)}</p>
    <p class="where" style="--c:${COLOR[c.served_by]}">Шард ${c.shard}. Картку віддав вузол ${n}${+n === c.shard ? ", основна копія" : ": основний вузол недоступний, тому прочитано копію"}.</p>
    <form class="reprice" data-reprice="${esc(id)}"><label for="newprice">Ціна, $</label><input id="newprice" type="number" min="0" step="0.01" value="${c.price_usd}"><button>Змінити ціну</button><span id="repriced"></span></form>
    <h3>Програма</h3><ol>${c.syllabus.map(s => `<li>${esc(s)}</li>`).join("")}</ol>
    ${c.reviews.length ? `<h3>Відгуки</h3>${c.reviews.map(r => `<p>${esc(r.author)} ставить ${r.rating} з 5. ${esc(r.text)}</p>`).join("")}` : ""}
    <h3>Схожі курси</h3><div class="sim" id="sim">Шукаємо в графі…</div>`;
  if (!dialog.open) dialog.showModal();
  dialog.scrollTop = 0;
  const s = await api(`/api/courses/${id}/similar?${new URLSearchParams(c.skills.map(x => ["skill", x]))}`).catch(() => ({ items: [], notice: "Рекомендації тимчасово недоступні." }));
  $("#sim").innerHTML = s.items.map(x => `<div><button class="quiet" data-course="${esc(x.course_id)}">${esc(x.title)}</button><small>спільних навичок: ${x.common}, рейтинг ${x.rating.toFixed(1).replace(".", ",")}</small></div>`).join("") || esc(s.notice || "Схожих курсів поки немає.");
}
async function openPerson(id) {
  const p = await api(`/api/instructors/${id}`);
  body.innerHTML = `<header><h2>${esc(p.full_name)}</h2><button data-close>Закрити</button></header><p>${esc(p.bio)} Країна: ${esc(p.country)}.</p>
    <h3>${plural(p.courses.total, "курс", "курси", "курсів")}${p.courses.capped ? " або більше" : ""}, за назвою</h3>${p.courses.lost_shards.length ? `<p class="notice">Недоступні шарди: ${p.courses.lost_shards.map(x => x + 1).join(", ")}. Показано лише частину курсів.</p>` : ""}<div class="sim">${p.courses.items.map(c => `<div><button class="quiet" data-course="${esc(c.course_id)}">${esc(c.title)}</button><small>${price(c.price_usd)}</small></div>`).join("")}</div>`;
  dialog.scrollTop = 0;
}
addEventListener("click", e => {
  const t = e.target.closest("button"); if (!t) return;
  if (t.dataset.course) openCourse(t.dataset.course);
  else if (t.dataset.person) openPerson(t.dataset.person);
  else if ("close" in t.dataset) dialog.close();
  else if (t.dataset.go) { pageNo += +t.dataset.go; search(); scrollTo(0, 0); }
  else if (t.dataset.profession) showPath(t.dataset.profession);
  else if (t.dataset.queue) act(t);
});
body.onsubmit = async e => {
  e.preventDefault(); const v = +$("#newprice").value;
  try { await api(`/api/courses/${e.target.dataset.reprice}/price`, "PATCH", { price_usd: v }); $("#repriced").textContent = "Зміну поставлено в чергу"; }
  catch { $("#repriced").textContent = "Черга недоступна, спробуйте пізніше"; }
};

/* ---------- шлях до професії ---------- */
async function showPath(name) {
  document.querySelectorAll("#professions button").forEach(b => b.classList.toggle("on", b.dataset.profession === name));
  const d = await api(`/api/professions/${encodeURIComponent(name)}`).catch(e => ({ items: [], notice: e.message }));
  const stages = [...new Set(d.items.map(i => i.depth))].sort((a, b) => b - a);
  $("#path").innerHTML = stages.map((depth, i) => `<div class="stage"><p>${i === 0 ? "Почніть із цього" : i === stages.length - 1 ? `Потрібно для професії` : `Крок ${i + 1}`}</p>${d.items.filter(x => x.depth === depth).map(x => `<article><h3>${esc(x.skill)}</h3><button class="quiet" data-course="${esc(x.course_id)}">${esc(x.title)}</button><small>рейтинг ${x.rating.toFixed(1).replace(".", ",")}, ${price(x.price_usd)}</small></article>`).join("")}</div>`).join("") || `<p>${esc(d.notice || "У графі ще немає курсів. Увімкніть запис на сторінці «Система».")}</p>`;
}

/* ---------- повзунки ---------- */
const SCALE = { write: [10, 5000, "write_rate"], read: [1, 500, "read_rate"], update: [1, 200, "update_rate"] };
const toRate = (k, x) => { const [a, b] = SCALE[k]; if (!+x) return 0; const v = a * (b / a) ** (x / 100), step = v >= 1000 ? 100 : v >= 100 ? 10 : v >= 20 ? 5 : 1; return Math.round(v / step) * step; };
const toPos = (k, v) => { const [a, b] = SCALE[k]; return v ? Math.max(1, 100 * Math.log(v / a) / Math.log(b / a)) : 0; };
let touched = 0;
for (const k in SCALE) {
  $(`#${k}`).oninput = e => {
    touched = Date.now(); const v = toRate(k, e.target.value); $(`#${k}-v`).textContent = num(v);
    clearTimeout(SCALE[k].t); SCALE[k].t = setTimeout(() => api("/api/control", "PUT", { [SCALE[k][2]]: v }).catch(() => {}), 120);
  };
}
$("#limit").onchange = e => { touched = Date.now(); api("/api/control", "PUT", { queue_limit: +e.target.value }).catch(() => {}); };

/* ---------- кільце ---------- */
let arcs = [];
function drawRing(s) {
  const at = (t, r) => { const a = 2 * Math.PI * t - Math.PI / 2; return `${(160 + r * Math.cos(a)).toFixed(2)} ${(160 + r * Math.sin(a)).toFixed(2)}`; };
  const svg = $("#ring");
  if (!svg.dataset.ready && arcs.length) {
    svg.innerHTML = arcs.map(([a, b, n]) => `<path data-n="${n}" d="M${at(a, 124)}A124 124 0 0 1 ${at(b, 124)}" fill="none" stroke="var(--n${n + 1})" stroke-width="34"/>`).join("")
      + `<text x="160" y="152" font-size="30" font-weight="650" letter-spacing="-1" id="ringtotal"></text><text x="160" y="178" font-size="14" style="fill:var(--soft)">курсів у базі</text><text x="160" y="202" font-size="14" id="ringrate" style="fill:var(--soft)"></text>`;
    svg.dataset.ready = 1;
  }
  if (!svg.dataset.ready) return;
  s.nodes.forEach((n, i) => svg.querySelectorAll(`[data-n="${i}"]`).forEach(p => p.style.opacity = n.up ? 1 : .18));
  $("#ringtotal").textContent = num(s.totals.saved); $("#ringrate").textContent = `${num(s.rate.saved)} за секунду`;
}

/* ---------- графіки ---------- */
const history = []; const NODES = [["node1", "Вузол 1"], ["node2", "Вузол 2"], ["node3", "Вузол 3"]];
function chart(el, prefix) {
  const W = el.clientWidth, H = el.clientHeight; if (!W) return;
  const L = 58, B = 24, T = 26, span = 180, data = history.slice(-span), now = data.at(-1)?.at ?? 0;
  const raw = Math.max(10, ...data.flatMap(d => NODES.map(([n]) => d[prefix + n] || 0))), p = 10 ** Math.floor(Math.log10(raw)), max = [1, 2, 5, 10].map(m => m * p).find(m => m >= raw);
  const x = t => L + (W - L - 8) * (1 - (now - t) / span), y = v => T + (H - T - B) * (1 - v / max);
  const grid = [0, .5, 1].map(k => `<line x1="${L}" x2="${W}" y1="${y(max * k)}" y2="${y(max * k)}" stroke="var(--line)"/><text x="${L - 8}" y="${y(max * k) + 4}" text-anchor="end">${num(max * k)}</text>`).join("");
  const ticks = [180, 120, 60, 0].map(s => `<text x="${x(now - s)}" y="${H - 4}" text-anchor="${s ? "middle" : "end"}">${s ? `${s / 60} хв тому` : "зараз"}</text>`).slice(W < 420 ? 2 : 1).join("");
  const lines = NODES.map(([n], i) => `<polyline fill="none" stroke="var(--n${i + 1})" stroke-width="2" stroke-linejoin="round" points="${data.map(d => `${x(d.at).toFixed(1)},${y(d[prefix + n] || 0).toFixed(1)}`).join(" ")}"/>`).join("");
  let svg = el.querySelector("svg");
  if (!svg) {
    el.innerHTML = `<svg></svg><div class="legend">${NODES.map(([, t], i) => `<span style="--c:var(--n${i + 1})">${t}</span>`).join("")}</div><div class="tip"></div>`;
    svg = el.querySelector("svg"); const tip = el.querySelector(".tip");
    el.onmousemove = e => {
      const r = el.getBoundingClientRect(), t = (history.at(-1)?.at ?? 0) - 180 * (1 - (e.clientX - r.left - L) / (r.width - L - 8));
      const d = history.reduce((a, b) => Math.abs(b.at - t) < Math.abs((a?.at ?? 0) - t) ? b : a, null); if (!d) return;
      tip.textContent = [new Date(d.at * 1000).toLocaleTimeString("uk-UA"), ...NODES.map(([n, name]) => `${name}: ${num(d[prefix + n])}`)].join("\n");
      tip.style.cssText = `display:block;top:30px;left:${Math.min(e.clientX - r.left + 14, r.width - 130)}px`;
    };
    el.onmouseleave = () => tip.style.display = "none";
  }
  svg.setAttribute("viewBox", `0 0 ${W} ${H}`); svg.innerHTML = grid + ticks + lines;
}

/* ---------- стан системи ---------- */
const MODE = { spill: "вивантажується на диск", handoff: "перерозподіляється сусідам" };
const asking = new Set();
async function act(b) {
  const { queue, action } = b.dataset;
  if (action === "clear" && !asking.has(queue)) { asking.add(queue); b.textContent = "Так, видалити дані з черги"; b.classList.add("danger"); return; }
  asking.delete(queue); b.disabled = true;
  await api(`/api/queues/${queue}/${action}`, "POST").catch(() => {});
}
function showSystem(s) {
  const c = s.control;
  if (Date.now() - touched > 1500) {
    for (const k in SCALE) { $(`#${k}`).value = toPos(k, c[SCALE[k][2]]); $(`#${k}-v`).textContent = num(c[SCALE[k][2]]); }
    $("#limit").value = c.queue_limit;
  }
  const slowed = c.write_rate && c.allowed_rate < c.write_rate, pr = $("#pressure");
  pr.classList.toggle("warn", !!slowed);
  pr.textContent = slowed ? `Найповніша черга зайнята на ${Math.round(c.fill * 100)}%. Генератору дозволено ${num(c.allowed_rate)} замість ${num(c.write_rate)} курсів за секунду.` : `Найповніша черга зайнята на ${Math.round(c.fill * 100)}%. Генератор працює на заданій швидкості.`;
  const alerts = JSON.stringify(s.alerts.map(a => a.queue));
  if ($("#alerts").dataset.key !== alerts) {
    asking.clear(); $("#alerts").dataset.key = alerts;
    $("#alerts").innerHTML = s.alerts.map(a => `<section class="alert" role="alert"><h2>Черга «${esc(a.title)}» майже повна</h2>
      <p>База не встигає забирати дані, тому запис сповільнено. Оберіть, що зробити з накопиченим. Якщо нічого не робити, генератор зупиниться, а дані залишаться в черзі.</p>
      <div><button data-queue="${a.queue}" data-action="spill">Вивантажити на диск</button>${a.can_handoff ? `<button data-queue="${a.queue}" data-action="handoff">Передати двом іншим вузлам</button>` : ""}<button data-queue="${a.queue}" data-action="clear">Очистити чергу</button></div></section>`).join("");
  }
  drawRing(s);
  $("#nodes").innerHTML = s.nodes.map((n, i) => `<div class="node ${n.up ? "" : "down"}" style="--c:var(--n${i + 1})"><b>${n.title}</b><span class="rate num">${n.up ? `${num(n.rate)}/с` : "вимкнено"}</span>
    <p class="num">Свій шард ${num(n.primary)}, копія вузла ${(i + 2) % 3 + 1}: ${num(n.replica)}${n.handoff ? `, зберігає для сусіда ${num(n.handoff)}` : ""}</p></div>`).join("");
  $("#queues").innerHTML = s.queues.map(q => `<div class="q" style="--c:${COLOR[q.name]};--w:${Math.min(100, q.fill * 100)}%"><b>${q.title}</b><span class="num">${num(q.size)}</span><i></i>
    <small>${q.mode !== "normal" ? MODE[q.mode] + (q.spill_mb ? `, файл ${String(q.spill_mb).replace(".", ",")} МБ` : "") : q.breaker === "closed" ? `пакет ${num(q.batch)} за ${num(q.ms)} мс` : q.breaker === "unknown" ? "немає даних від воркера" : `запобіжник відкрито, дані чекають`}</small></div>`).join("");
  $("#queuefoot").textContent = `Місткість кожної черги: ${num(c.queue_limit)}. ${s.queue_memory_mb == null ? "Черга недоступна, генератор чекає." : `Пам'ять черг: ${num(s.queue_memory_mb)} МБ. Відхилених пакетів: ${num(s.dead)}.`}`;
  $("#services").innerHTML = s.services.map(x => `<li><span>${x.title} <small>${x.tech}</small></span><span class="${x.up ? "ok" : "no"}">${x.up ? "працює" : "недоступно"}</span></li>`).join("");
  const ms = v => `${String(v).replace(".", ",")} мс`;
  $("#reads").innerHTML = `<tr><th>Запит<th class="r">за секунду<th class="r">половина швидша за<th class="r">95% швидші за</tr>${[["card", "Картка, MongoDB"], ["search", "Пошук, OpenSearch"]].map(([k, t]) => `<tr><td>${t}<td class="r">${String(s.reads[k].rps).replace(".", ",")}<td class="r">${ms(s.reads[k].p50)}<td class="r">${ms(s.reads[k].p95)}</tr>`).join("")}`;
  const h = s.cache, all = h.hits + h.misses, share = all ? h.hits / all * 100 : 0;
  $("#cache").innerHTML = `<div class="hit"><i style="width:${share}%"></i></div><p class="foot">Влучань ${num(share)}% (${num(h.hits)} з ${num(all)}).${h.bypassed ? ` Без кешу оброблено ${num(h.bypassed)}.` : ""}</p>`;
  $("#searches").innerHTML = s.searches.length ? `<tr><th>Запит<th>Ключ кешу<th>Статус<th class="r">Час</tr>${s.searches.slice(0, 8).map(q => `<tr><td>${esc(q.query)}<td>${esc(q.normalized)}<td class="${q.status === "Пусто" ? "no" : "ok"}">${q.status}${q.total ? `, ${num(q.total)}` : ""}<td class="r">${ms(q.ms)}<br><small class="foot">${esc(q.source)}</small></tr>`).join("")}` : "<tr><td>Тут з'являться запити зі сторінки «Каталог».</td></tr>";
  $("#feed").innerHTML = s.written.slice(-6).reverse().map(w => `<li style="--c:${COLOR[w.node]}">${esc(w.title)}</li>`).join("") || "<li>Увімкніть запис повзунком ліворуч.</li>";
  chart($("#c-rate"), ""); chart($("#c-queue"), "q_");
}
function pulse(s) {
  const down = [...s.nodes, ...s.services].filter(x => !x.up).map(x => x.title);
  $("#pulse").textContent = down.length ? `Недоступно: ${down.join(", ")}` : `Записуємо ${num(s.rate.saved)} курсів за секунду, усі складові працюють`;
  $("#pulse").classList.toggle("bad", down.length > 0);
}
function listen() {
  const es = new EventSource("/api/stats/stream");
  es.addEventListener("history", e => { history.length = 0; history.push(...JSON.parse(e.data)); });
  es.onmessage = e => {
    const s = JSON.parse(e.data); if (!s.nodes) return;
    history.push({ at: s.at, ...Object.fromEntries(s.nodes.map(n => [n.name, n.rate])), ...Object.fromEntries(s.queues.map(q => [`q_${q.name}`, q.size])) });
    if (history.length > 400) history.splice(0, 100);
    pulse(s); if (!$("#system").hidden) showSystem(s);
  };
  es.onerror = () => { $("#pulse").textContent = "Немає зв'язку з бекендом"; $("#pulse").classList.add("bad"); };
}

const d = await api("/api/dictionaries");
arcs = d.arcs;
$("[name=category]").insertAdjacentHTML("beforeend", d.categories.map(c => `<option>${esc(c)}</option>`).join(""));
$("#professions").innerHTML = d.professions.map(p => `<button data-profession="${esc(p)}">${esc(p)}</button>`).join("");
route(); search(); listen(); showPath("ML-інженер");
