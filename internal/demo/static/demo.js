// Polls the cluster view four times a second, keeps the node cards and the
// drawing current and animates every message the nodes send each other.
(() => {
  "use strict";
  const SVG = "http://www.w3.org/2000/svg";
  const FLIGHT_MS = 420;   // how long a message takes to cross
  const MAX_FLIGHTS = 160; // messages in the air at once; the rest are skipped
  const POLL_MS = 250;

  const $ = (sel, root = document) => root.querySelector(sel);
  const $$ = (sel, root = document) => Array.from(root.querySelectorAll(sel));
  const flights = $("#flights");
  const notice = $("#notice");
  const result = $("#result");
  const cooldown = $("#cooldown");

  const pos = {};
  for (const v of $$(".vertex")) pos[v.dataset.node] = { x: +v.dataset.x, y: +v.dataset.y };

  let next = 0;          // cursor into the server's messages
  let cooldownUntil = 0; // when the chaos buttons work again
  let lastEvents = "";
  let active = [];       // messages in the air

  // ---- polling ----

  async function poll() {
    try {
      const res = await fetch("/api/state?since=" + next, { headers: { Accept: "application/json" } });
      if (res.ok) {
        const s = await res.json();
        apply(s);
      }
    } catch (_) {
      // The demo server restarted or the network blinked; try again.
    }
    setTimeout(poll, POLL_MS);
  }

  function apply(s) {
    const skew = Date.now() - s.now;
    next = s.next;
    cooldownUntil = s.cooldownUntil ? s.cooldownUntil + skew : 0;
    const leader = s.nodes.find((n) => n.id === s.leader);
    for (const n of s.nodes) updateNode(n, leader);
    launch(s.messages);
    renderEvents(s.events, skew);
    renderCooldown();
  }

  function roleOf(n) {
    if (!n.up) return "down";
    if (n.status.isolatedMs > 0) return "cut off";
    return n.status.state;
  }

  function updateNode(n, leader) {
    const role = roleOf(n);
    const card = $(`.node[data-node="${n.id}"]`);
    const vertex = $(`.vertex[data-node="${n.id}"]`);
    if (vertex) {
      vertex.dataset.role = role;
      $("[data-field=sub]", vertex).textContent = n.up ? `${role} · t${n.status.term}` : "down";
    }
    if (!card) return;
    card.dataset.role = role;
    const set = (field, text) => { const el = $(`[data-field=${field}]`, card); if (el) el.textContent = text; };
    set("role", role);
    if (n.up) {
      set("term", n.status.term);
      set("last", n.status.lastIndex);
      set("commit", n.status.commit);
      set("applied", n.status.applied);
      set("snapshot", n.status.snapshot);
    }
    set("process", processText(n));
    const data = n.status.data || {};
    const lead = leader && leader.status.data ? leader.status.data : null;
    for (const row of $$("tr[data-key]", card)) {
      const k = row.dataset.key;
      const td = row.querySelector("td");
      td.textContent = data[k] || "";
      // A copy that differs from the leader's has not caught up yet.
      td.classList.toggle("stale", !!lead && n.up && (data[k] || "") !== (lead[k] || ""));
    }
  }

  function processText(n) {
    const p = n.process || {};
    const restarts = p.restarts ? `, restarted ${p.restarts}×` : "";
    const left = p.restartAt ? Math.max(0, Math.ceil((p.restartAt - Date.now()) / 1000)) : 0;
    switch (p.state) {
      case "killed": return `Process killed; the supervisor restarts it in ${left} s.`;
      case "crashed": return `Process exited; restarting in ${left} s.`;
      case "running":
        if (!n.up) return `Process starting${restarts}.`;
        if (n.status.isolatedMs > 0) return `Cut off from its peers for ${Math.ceil(n.status.isolatedMs / 1000)} s more.`;
        if (n.behind) return `Catching up${restarts}.`;
        return `Process running${restarts}.`;
      default: return n.up ? "Process running." : "Unreachable.";
    }
  }

  // ---- messages ----

  function kindOf(m) {
    if (m.dropped) return "dropped";
    switch (m.type) {
      case "Vote": case "VoteResp": return "vote";
      case "Snap": return "snap";
      case "AppResp": return "resp";
      default: return "app";
    }
  }

  function radius(m) {
    switch (m.type) {
      case "Snap": return 8;
      case "Vote": return 6;
      case "VoteResp": return m.ok ? 5 : 3.5;
      case "App": return m.entries > 0 ? Math.min(4 + m.entries, 8) : 3.5;
      default: return 3;
    }
  }

  function launch(msgs) {
    if (!msgs.length) return;
    // Spread the batch over the poll interval in the order it was sent.
    const t0 = msgs[0].at;
    const now = performance.now();
    for (const m of msgs) {
      if (active.length >= MAX_FLIGHTS) break;
      const a = pos[m.from], b = pos[m.to];
      if (!a || !b) continue;
      const c = document.createElementNS(SVG, "circle");
      c.setAttribute("class", "flight " + kindOf(m));
      c.setAttribute("r", radius(m));
      c.setAttribute("cx", a.x);
      c.setAttribute("cy", a.y);
      flights.appendChild(c);
      active.push({ el: c, a, b, start: now + Math.min(Math.max(m.at - t0, 0), POLL_MS), dropped: m.dropped });
    }
  }

  function frame(t) {
    active = active.filter((f) => {
      let p = (t - f.start) / FLIGHT_MS;
      if (p < 0) { f.el.style.opacity = 0; return true; }
      // A dropped message dies halfway.
      const end = f.dropped ? 0.5 : 1;
      if (p >= end) { f.el.remove(); return false; }
      const e = p < 0.5 ? 2 * p * p : 1 - Math.pow(-2 * p + 2, 2) / 2;
      // Start and end at the rim of the circles, not their centers.
      const dx = f.b.x - f.a.x, dy = f.b.y - f.a.y, len = Math.hypot(dx, dy) || 1, rim = 46 / len;
      const q = rim + e * (1 - 2 * rim);
      f.el.setAttribute("cx", f.a.x + dx * q);
      f.el.setAttribute("cy", f.a.y + dy * q);
      f.el.style.opacity = f.dropped ? 1 - p / end : 1;
      return true;
    });
    requestAnimationFrame(frame);
  }

  // ---- events and cooldown ----

  function clock(ms) {
    const d = new Date(ms);
    return d.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" });
  }

  function renderEvents(events, skew) {
    const key = events.length ? events[events.length - 1].at + ":" + events.length : "";
    if (key === lastEvents) return;
    lastEvents = key;
    const list = $("#events");
    list.replaceChildren(...events.slice().reverse().map((e) => {
      const li = document.createElement("li");
      li.dataset.kind = e.kind;
      const time = document.createElement("time");
      time.textContent = clock(e.at + skew);
      li.append(time, e.text);
      return li;
    }));
    if (!events.length) {
      const li = document.createElement("li");
      li.className = "muted";
      li.textContent = "Nothing yet: try the buttons above.";
      list.append(li);
    }
  }

  function renderCooldown() {
    const left = Math.ceil((cooldownUntil - Date.now()) / 1000);
    const resting = left > 0;
    for (const b of $$("[data-chaos]")) b.disabled = resting;
    cooldown.hidden = !resting;
    if (resting) cooldown.textContent = `Kill and cut-off buttons are shared by every visitor and rest for ${left} s so everyone can watch the cluster recover.`;
  }

  // ---- forms ----

  function say(el, text, error) {
    el.textContent = text;
    el.hidden = false;
    if (error) el.dataset.kind = "error"; else delete el.dataset.kind;
  }

  async function submit(form, action, out) {
    const buttons = $$("button", form);
    buttons.forEach((b) => (b.disabled = true));
    try {
      const res = await fetch(action, {
        method: "POST",
        headers: { Accept: "application/json", "Content-Type": "application/x-www-form-urlencoded" },
        body: new URLSearchParams(new FormData(form)),
      });
      const r = await res.json();
      return { ok: res.ok && r.ok, r };
    } catch (_) {
      say(out, "The demo did not answer; try again.", true);
      return { ok: false, r: null };
    } finally {
      buttons.forEach((b) => (b.disabled = false));
      renderCooldown();
    }
  }

  for (const form of $$(".actions form")) {
    form.addEventListener("submit", async (ev) => {
      ev.preventDefault();
      const { ok, r } = await submit(form, form.getAttribute("action"), notice);
      if (r) say(notice, ok ? r.message + ". Watch the drawing and the log below." : r.message, !ok);
      if (ok) {
        cooldownUntil = Date.now() + 30000;
        renderCooldown();
      }
    });
  }

  const kv = $("#kv");
  kv.addEventListener("submit", async (ev) => {
    ev.preventDefault();
    const action = ev.submitter && ev.submitter.getAttribute("formaction") || kv.getAttribute("action");
    if (action === "/write" && !kv.checkValidity()) { kv.reportValidity(); return; }
    say(result, action === "/write" ? "Writing…" : "Reading…", false);
    const { ok, r } = await submit(kv, action, result);
    if (!r) return;
    say(result, ok ? `${r.message} · leader node ${r.node} · ${r.ms} ms` : r.message, !ok);
  });

  setInterval(renderCooldown, 1000);
  requestAnimationFrame(frame);
  poll();
})();
