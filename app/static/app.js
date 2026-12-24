// The review page. Text from the database is only ever set as text, never as HTML.

const $ = (id) => document.getElementById(id);
const STATUSES = { OPEN: "Open", ESCALATED: "Escalated", BLOCKED: "Blocked", CLEARED: "Cleared" };
const DECISIONS = { BLOCK: "Block", CLEAR: "Clear", ESCALATE: "Escalate" };
const RESULT = { BLOCK: "BLOCKED", CLEAR: "CLEARED", ESCALATE: "ESCALATED" };
const DONE = { BLOCK: "Blocked", CLEAR: "Cleared", ESCALATE: "Escalated" };

const state = { status: "OPEN", rows: [], open: null, sending: false };
// A decision whose answer never came. Trying again sends the same id, so it is stored only once.
let unconfirmed = null;
let listRequest = 0;
let detailRequest = 0;

const money = (value) =>
  new Intl.NumberFormat("en-IN", { style: "currency", currency: "INR", maximumFractionDigits: 0 })
    .format(value);
const time = (value) =>
  new Intl.DateTimeFormat("en-IN", { dateStyle: "medium", timeStyle: "short", timeZone: "Asia/Kolkata" })
    .format(new Date(value));
const words = (value) => (value ? value.replaceAll("_", " ").toLowerCase() : "");
const capital = (value) => value.charAt(0).toUpperCase() + value.slice(1);
const score = (value) => (Math.floor(value * 1000) / 10).toFixed(1); // Never rounds up to 100.0

function h(tag, props = {}, ...children) {
  const node = Object.assign(document.createElement(tag), props);
  node.append(...children.filter((child) => child !== null && child !== undefined));
  return node;
}

async function api(path, options = {}) {
  let response;
  try {
    response = await fetch(path, options);
  } catch {
    throw { kind: "offline", detail: "The app can't be reached. Check your connection." };
  }
  const body = await response.json().catch(() => null);
  if (response.ok && body !== null) return body;
  if (body === null) {
    throw { kind: "offline", detail: "The app didn't answer. It may have been stopped." };
  }
  const detail = typeof body.detail === "string" ? body.detail : "The app refused this request.";
  throw { ...body, code: response.status, detail };
}

function banner(problem, retry) {
  $("banner").replaceChildren();
  $("banner").hidden = !problem;
  if (!problem) return;
  $("banner").append(problem.detail ?? "Something went wrong in this page.");
  const again = h("button", { type: "button", className: "quiet", textContent: "Try again" });
  again.onclick = retry;
  $("banner").append(again);
}

function toast(text) {
  $("toast").textContent = text;
  $("toast").classList.add("shown");
  clearTimeout(toast.timer);
  toast.timer = setTimeout(() => $("toast").classList.remove("shown"), 4000);
}

// Queue

function showStatuses(counts = []) {
  const totals = Object.fromEntries(Object.keys(STATUSES).map((s) => [s, 0]));
  for (const { status, n } of counts) totals[status] += n;
  $("statuses").replaceChildren(
    ...Object.entries(STATUSES).map(([status, name]) => {
      const number = counts.length ? totals[status].toLocaleString("en-IN") : "–";
      const button = h("button", { type: "button" }, h("b", {}, number), h("span", {}, name));
      button.setAttribute("aria-current", String(status === state.status));
      button.onclick = () => {
        state.status = status;
        load();
      };
      return button;
    }),
  );
}

async function loadSummary() {
  const summary = await api("/api/summary");
  $("analyst").textContent = summary.analyst;
  $("published").textContent = summary.published_at
    ? `Alerts updated ${time(summary.published_at)}`
    : "";
  showStatuses(summary.counts);
}

function query(more) {
  const params = new URLSearchParams({ status: state.status });
  if ($("severity").value) params.set("severity", $("severity").value);
  if ($("pattern").value) params.set("pattern", $("pattern").value);
  const last = state.rows.at(-1);
  if (more && last) {
    params.set("after_score", last.risk_score);
    params.set("after_id", last.txn_id);
  }
  return `/api/alerts?${params}`;
}

async function load(more = false) {
  const request = ++listRequest;
  if (!more) {
    state.rows = [];
    $("list").replaceChildren(...Array.from({ length: 6 }, () => h("li", { className: "wait" })));
    for (const tab of $("statuses").children) {
      tab.setAttribute("aria-current", String(tab.textContent.endsWith(STATUSES[state.status])));
    }
  }
  $("more").hidden = true;
  try {
    const [rows] = await Promise.all([api(query(more)), loadSummary()]);
    if (request !== listRequest) return; // The analyst has moved on to another list
    state.rows.push(...rows);
    banner(null);
    showList();
    $("more").hidden = rows.length < 50;
  } catch (problem) {
    if (request !== listRequest) return;
    if (!more) {
      $("list").replaceChildren(
        h("li", { className: "empty" }, h("strong", {}, "No alerts to show"), "They could not be loaded."),
      );
    }
    $("more").hidden = !more;
    banner(problem, () => load(more));
  }
}

function showList() {
  if (!state.rows.length) {
    const filtered = $("severity").value || $("pattern").value;
    const title = filtered ? "No alerts match" : `No ${STATUSES[state.status].toLowerCase()} alerts`;
    const next = filtered
      ? "Choose another severity or pattern."
      : state.status === "OPEN"
        ? "Everything has been reviewed. New alerts appear after the next refresh."
        : "Alerts appear here once someone decides on them.";
    $("list").replaceChildren(h("li", { className: "empty" }, h("strong", {}, title), next));
    return;
  }
  $("list").replaceChildren(
    ...state.rows.map((row) => {
      const high = row.severity === "HIGH";
      const button = h(
        "button",
        { type: "button" },
        h("strong", {}, money(row.amount)),
        h("span", { className: `score${high ? " high" : ""}` }, `Risk ${score(row.risk_score)}`),
        h("span", {}, capital(words(row.likely_pattern) || (row.payee_category ?? "no pattern"))),
        h("span", { className: "when" }, time(row.event_ts)),
      );
      button.setAttribute("aria-current", String(row.txn_id === state.open?.txn_id));
      button.onclick = () => openAlert(row.txn_id);
      return h("li", {}, button);
    }),
  );
}

// Detail

async function openAlert(id) {
  if (state.sending) return;
  if (unconfirmed && unconfirmed.txn_id !== id) {
    if (!confirm("Your last decision was not confirmed. Leave it?")) return;
    unconfirmed = null;
  }
  const request = ++detailRequest;
  document.body.classList.add("reading");
  try {
    const alert = await api(`/api/alerts/${encodeURIComponent(id)}`);
    if (request !== detailRequest) return;
    banner(null);
    showAlert(alert);
    $("detail").scrollTop = 0;
    $("detail").focus({ preventScroll: true });
  } catch (problem) {
    if (request !== detailRequest) return;
    if (problem.code === 404) {
      showNothing(problem.detail);
      load();
    } else {
      banner(problem, () => openAlert(id));
    }
  }
}

function showNothing(text = "Choose an alert to read what happened.") {
  state.open = null;
  $("detail").replaceChildren(backButton(), h("p", { className: "empty" }, text));
}

function backButton() {
  const back = h("button", { type: "button", className: "quiet back", textContent: "Back to the list" });
  back.onclick = () => document.body.classList.remove("reading");
  return back;
}

function showAlert(alert, problem = "", note = "") {
  state.open = alert;
  const about = {
    Payer: alert.payer,
    Payee: alert.payee,
    "Payee is": alert.payee_category ? `a ${alert.payee_category} merchant` : "a person",
    Payment: `${words(alert.txn_type).toUpperCase()}, ${words(alert.txn_status)}`,
    City: alert.city ?? "Unknown",
    "Payment id": alert.txn_id,
  };
  $("detail").replaceChildren(
    backButton(),
    h(
      "div",
      { className: "headline" },
      h("h2", {}, money(alert.amount)),
      h("span", { className: `status ${alert.status}` }, STATUSES[alert.status]),
    ),
    h("p", { className: "meta" }, `${time(alert.event_ts)}, risk ${score(alert.risk_score)} of 100`),
    h("p", { className: "summary" }, alert.description),
    h(
      "p",
      { className: "source" },
      alert.description_by === "AI"
        ? "Written by AI from the facts below. Decide from the facts."
        : "Written from fixed templates.",
    ),
    h("h3", {}, "Facts"),
    h("ul", { className: "facts" }, ...alert.facts.map((fact) => h("li", {}, fact))),
    decisionForm(alert, problem, note),
    h("h3", {}, "Details"),
    h(
      "dl",
      { className: "about" },
      ...Object.entries(about).map(([name, value]) =>
        h("div", {}, h("dt", {}, name), h("dd", {}, value ?? "Unknown")),
      ),
    ),
    ...history(alert),
    ...samePayer(alert),
  );
  showList();
}

function history(alert) {
  if (!alert.decisions.length) return [];
  return [
    h("h3", {}, "Decisions"),
    h(
      "ol",
      { className: "history" },
      ...alert.decisions.map((d) =>
        h(
          "li",
          {},
          h("span", { className: `status ${RESULT[d.decision]}` }, DONE[d.decision]),
          d.note ? h("p", {}, d.note) : null,
          h("small", {}, `${d.decided_by}, ${time(d.decided_at)}`),
        ),
      ),
    ),
  ];
}

function samePayer(alert) {
  if (!alert.same_payer.length) return [];
  return [
    h("h3", {}, "Other alerts of this payer"),
    h(
      "ul",
      { className: "same" },
      ...alert.same_payer.map((other) => {
        const text = `${money(other.amount)}, ${time(other.event_ts)}, ${words(other.status)}`;
        const button = h("button", { type: "button", textContent: text });
        button.onclick = () => openAlert(other.txn_id);
        return h("li", {}, button);
      }),
    ),
  ];
}

function decisionForm(alert, problem, note) {
  const settled = alert.status === "BLOCKED" || alert.status === "CLEARED";
  const text = h("textarea", { id: "note", maxLength: 1000, value: note });
  const buttons = Object.entries(DECISIONS).map(([decision, name]) => {
    const button = h("button", { type: "button", className: decision, textContent: name });
    button.disabled = RESULT[decision] === alert.status;
    button.onclick = () => decide(alert, decision, text.value);
    return button;
  });
  const retry = h("button", { type: "button", className: "quiet", textContent: "Send it again" });
  retry.onclick = send;
  return h(
    "form",
    { className: "decide", onsubmit: (event) => event.preventDefault() },
    h("label", { htmlFor: "note" }, settled ? "Why do you change this decision?" : "Note"),
    text,
    unconfirmed ? retry : h("div", { className: "actions" }, ...buttons),
    problem ? h("p", { className: "problem", role: "alert" }, problem) : null,
    settled || unconfirmed
      ? null
      : h("p", { className: "hint" }, "A note is needed only to escalate."),
  );
}

function decide(alert, decision, note) {
  const settled = alert.status === "BLOCKED" || alert.status === "CLEARED";
  if (!note.trim() && (settled || decision === "ESCALATE")) {
    const why = settled ? "Add a note that says why." : "Add a note for the person who takes over.";
    showAlert(alert, why, note);
    $("note").focus();
    return;
  }
  unconfirmed = {
    txn_id: alert.txn_id,
    decision_id: crypto.randomUUID(),
    version: alert.version,
    decision,
    note,
  };
  send();
}

async function send() {
  if (state.sending || !unconfirmed) return;
  const { txn_id, ...body } = unconfirmed;
  const before = state.open;
  $("toast").classList.remove("shown");
  state.sending = true;
  for (const button of $("detail").querySelectorAll(".decide button")) button.disabled = true;
  try {
    const alert = await api(`/api/alerts/${encodeURIComponent(txn_id)}/decisions`, {
      method: "POST",
      headers: { "Content-Type": "application/json", "X-Requested-With": "review-app" },
      body: JSON.stringify(body),
    });
    state.sending = false;
    unconfirmed = null;
    toast(`${DONE[body.decision]}. The decision is stored.`);
    next(alert);
  } catch (problem) {
    state.sending = false;
    if (problem.code && problem.code < 500) {
      unconfirmed = null; // Refused, so nothing was stored
      showAlert(problem.alert ?? before, `${problem.detail} Your decision was not stored.`, body.note);
      loadSummary().catch(() => {});
    } else {
      showAlert(before, `${problem.detail} Your decision is not confirmed yet.`, body.note);
      $("note").disabled = true; // The same decision is sent again, so it must not change
    }
  }
}

/** Take the decided alert off this list and open the one after it. */
function next(decided) {
  const index = state.rows.findIndex((row) => row.txn_id === decided.txn_id);
  if (index >= 0 && decided.status !== state.status) state.rows.splice(index, 1);
  loadSummary().catch((problem) => banner(problem, () => load()));
  const following = index >= 0 ? state.rows[index] : null;
  if (following) {
    showList();
    openAlert(following.txn_id);
  } else {
    showAlert(decided);
    if (!state.rows.length) load();
  }
}

for (const id of ["severity", "pattern"]) $(id).onchange = () => load();
$("refresh").onclick = () => load();
$("more").onclick = () => load(true);
addEventListener("beforeunload", (event) => {
  if (unconfirmed) event.preventDefault();
});

showStatuses();
showNothing();
load();
