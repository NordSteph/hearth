// Hearth PWA — клиентская оболочка (фаза 4).
//
// Чистое ядро (parseHearthURI, nextBackoffMs, makeClientStore, authErrAction,
// wsURLFor) покрыто тестами internal/web/app/app.test.mjs (node --test).
// DOM-связка ниже работает только в браузере; в Node импорт безопасен.
// Ресурсы раздаются демоном на /app/* и кэшируются service worker'ом (sw.js).

export const STORAGE_KEY = 'hearth_client_v1';

const BACKOFF_MIN_MS = 1000;
const BACKOFF_MAX_MS = 30000;

// --- чистое ядро -------------------------------------------------------------

// Разбор ссылки сопряжения «hearth://host[:порт]#код».
// Успех: {ok:true, server:'http://host[:порт]', code}; иначе {ok:false}.
export function parseHearthURI(text) {
  if (typeof text !== 'string') return { ok: false };
  let u;
  try {
    u = new URL(text.trim());
  } catch {
    return { ok: false };
  }
  if (u.protocol !== 'hearth:') return { ok: false };
  const host = u.hostname;
  if (!host) return { ok: false };
  const code = u.hash.slice(1);
  if (!code) return { ok: false };
  const port = u.port;
  if (port !== '') {
    const n = Number(port);
    if (!Number.isInteger(n) || n < 1 || n > 65535) return { ok: false };
  }
  const server = 'http://' + host + (port !== '' ? ':' + port : '');
  return { ok: true, server, code };
}

// Извлечение параметра из фрагмента URL: '#code=***' → 'ABC123';
// '#a=1&code=***' → 'XYZ789'. Нет параметра или он пуст — ''.
export function extractHashParam(hash, key) {
  const h = String(hash || '').replace(/^#/, '');
  for (const part of h.split('&')) {
    const i = part.indexOf('=');
    if (i > 0 && part.slice(0, i) === key) {
      try {
        return decodeURIComponent(part.slice(i + 1));
      } catch {
        return part.slice(i + 1);
      }
    }
  }
  return '';
}

// Разбор ссылки сопряжения (Hearth v1, этап 6): «hearth://host[:порт]#код»
// и «https://host[/путь]#code=***». Успех: {ok:true, server, code}; иначе
// {ok:false}. server — origin для будущего WS-подключения (https→wss).
export function parsePairLink(text) {
  if (typeof text !== 'string') return { ok: false };
  const t = text.trim();
  if (!t) return { ok: false };
  if (/^hearth:/i.test(t)) return parseHearthURI(t);
  let u;
  try {
    u = new URL(t);
  } catch {
    return { ok: false };
  }
  if (u.protocol !== 'https:' || !u.hostname) return { ok: false };
  const code = extractHashParam(u.hash, 'code');
  if (!code) return { ok: false };
  return { ok: true, server: u.origin, code };
}

// Экспоненциальная задержка переподключения: 1с, 2с, 4с, …, потолок 30с.
export function nextBackoffMs(attempt) {
  const a = Math.max(1, Math.floor(Number(attempt) || 1));
  return Math.min(BACKOFF_MIN_MS * 2 ** (a - 1), BACKOFF_MAX_MS);
}

// Хранилище учётных данных клиента: одна запись hearth_client_v1 в localStorage.
// load() возвращает полную запись либо null (битый JSON / неполная схема).
export function makeClientStore(storage) {
  const FIELDS = ['server', 'token', 'device_id', 'device_name'];
  return {
    load() {
      let raw = null;
      try {
        raw = storage.getItem(STORAGE_KEY);
      } catch {
        return null;
      }
      if (!raw) return null;
      let rec;
      try {
        rec = JSON.parse(raw);
      } catch {
        return null;
      }
      if (!rec || typeof rec !== 'object') return null;
      for (const k of FIELDS) {
        if (typeof rec[k] !== 'string' || rec[k] === '') return null;
      }
      return {
        server: rec.server,
        token: rec.token,
        device_id: rec.device_id,
        device_name: rec.device_name,
      };
    },
    save(rec) {
      const out = {};
      for (const k of FIELDS) out[k] = String(rec[k] ?? '');
      storage.setItem(STORAGE_KEY, JSON.stringify(out));
    },
    clear() {
      try {
        storage.removeItem(STORAGE_KEY);
      } catch {
        // хранилище недоступно — нечего очищать
      }
    },
  };
}

// Реакция на auth.err: отозванный/неизвестный токен — сброс хранилища и
// возврат на экран сопряжения ('pairing'); любая иная ошибка — 'error'.
export function authErrAction(message, store) {
  const m = String(message || '').toLowerCase();
  if (m.includes('отозван') || m.includes('неизвестн')) {
    store.clear();
    return 'pairing';
  }
  return 'error';
}

// Адрес WebSocket по адресу сервера: http→ws, https→wss, путь /ws.
export function wsURLFor(server) {
  const base = String(server || '').replace(/\/+$/, '');
  if (base.startsWith('https://')) return 'wss://' + base.slice('https://'.length) + '/ws';
  if (base.startsWith('http://')) return 'ws://' + base.slice('http://'.length) + '/ws';
  return 'ws://' + base + '/ws';
}

// Пользовательский ввод адреса: «host[:порт]» → «http://host[:порт]»;
// допускаются только http/https. Возвращает null при мусоре.
export function normalizeServerInput(text) {
  let s = String(text || '').trim().replace(/\/+$/, '');
  if (!s) return null;
  if (!/^https?:\/\//i.test(s)) s = 'http://' + s;
  try {
    const u = new URL(s);
    if (u.protocol !== 'http:' && u.protocol !== 'https:') return null;
    if (!u.hostname) return null;
    return u.origin;
  } catch {
    return null;
  }
}

// Решение о переподключении по сообщению tunnel.url/server.url (v1 этап 4
// «Устойчивость»). Сервер присылает tunnel.url при каждом подключении,
// поэтому безусловное переподключение даёт бесконечный луп: клиент
// подключается, получает тот же адрес, подключается снова… Переподключаемся
// только если адрес действительно изменился. При мусорном вводе сохраняем
// старый адрес и не переподключаемся.
export function resolveTunnelURL(currentServer, msgURL) {
  const url = normalizeServerInput(msgURL);
  const cur = normalizeServerInput(currentServer || '');
  if (!url) return { server: cur || '', reconnect: false };
  return { server: url, reconnect: cur !== url };
}

// --- модель представления и редьюсер (задача 4) ------------------------------

// Представление клиента: агенты, сессии, стенограмма, активный поток чата.
export function initialView() {
  return {
    agents: [], sessions: [], messages: [], controls: [],
    stream: null, sessionId: null, agentId: null,
  };
}

// Нужен ли перечитывании истории открытой сессии после переподключения
// (v1 этап 4 «Устойчивость»): телефон вернулся и показывает пропущенное,
// пока был отключён. История берётся с сервера, а не из локального кэша.
export function needsHistoryResync(view) {
  return !!(view && view.sessionId);
}

// beginChat открывает новый запрос: добавляет сообщение пользователя
// и включает поток с идентификатором reqId.
export function beginChat(view, reqId, text) {
  return {
    ...view,
    messages: view.messages.concat([{ role: 'user', text: String(text ?? '') }]),
    stream: { reqId },
  };
}

// applyServerMessage — чистая функция: применяет одно серверное
// сообщение к представлению. Дельты со старым req_id игнорируются;
// history.messages приходит от сервера хронологически (сначала старые —
// тот же порядок, в котором сообщения лежат в сторе и в транскрипте
// Hermes) и отображается как есть: старые сверху. Неизвестные типы
// возвращают представление без изменений.
export function applyServerMessage(view, msg) {
  switch (msg && msg.type) {
    case 'agents.list':
      return { ...view, agents: msg.agents || [] };

    case 'sessions.list':
    case 'history.sessions':
      return { ...view, sessions: msg.sessions || [] };

    case 'history.messages': {
      const chrono = (msg.messages || [])
        .map((m) => ({ role: m.role, text: m.text }));
      return {
        ...view,
        messages: chrono,
        controls: [],
        stream: null,
        sessionId: msg.session_id || view.sessionId,
      };
    }

    case 'chat.delta': {
      if (view.stream && msg.req_id !== view.stream.reqId) return view;
      const messages = view.messages.slice();
      const last = messages[messages.length - 1];
      if (view.stream && last && last.role === 'assistant' && !last.done) {
        messages[messages.length - 1] = { ...last, text: last.text + String(msg.text ?? '') };
      } else {
        messages.push({ role: 'assistant', text: String(msg.text ?? ''), done: false });
      }
      return {
        ...view,
        messages,
        stream: { reqId: msg.req_id },
        sessionId: msg.session_id || view.sessionId,
      };
    }

    case 'chat.done': {
      if (view.stream && msg.req_id !== view.stream.reqId) return view;
      const messages = view.messages.slice();
      const last = messages[messages.length - 1];
      if (last && last.role === 'assistant' && !last.done) {
        messages[messages.length - 1] = { ...last, done: true };
      }
      // Ход этой сессии завершён: её карточки контроля устарели (шлюз должен
      // прислать settled; это страховка от пропущенного события).
      const sid = msg.session_id || view.sessionId;
      return {
        ...view,
        messages,
        controls: (view.controls || []).filter((ct) => ct.session_id !== sid),
        stream: null,
        sessionId: sid,
      };
    }

    case 'chat.err': {
      if (view.stream && msg.req_id !== view.stream.reqId) return view;
      return {
        ...view,
        messages: view.messages.concat([{ role: 'error', text: String(msg.error || 'ошибка запроса') }]),
        controls: [],
        stream: null,
      };
    }

    // --- Hearth v1, этап 5 «Подтверждения и остановка» ---

    case 'approval.request':
      return {
        ...view,
        controls: (view.controls || []).concat([{
          kind: 'approval',
          session_id: msg.session_id || view.sessionId,
          prompt_id: msg.prompt_id,
          generation: msg.execution_generation,
          command: msg.command,
          description: msg.description,
          choices: msg.choices || [],
        }]),
      };

    case 'clarify.request':
      return {
        ...view,
        controls: (view.controls || []).concat([{
          kind: 'clarify',
          session_id: msg.session_id || view.sessionId,
          prompt_id: msg.prompt_id,
          generation: msg.execution_generation,
          question: msg.question,
          choices: msg.choices || [],
          multi_select: !!msg.multi_select,
        }]),
      };

    case 'approval.settled':
    case 'clarify.settled': {
      const kind = msg.type === 'approval.settled' ? 'approval' : 'clarify';
      return {
        ...view,
        controls: (view.controls || []).filter(
          (ct) => !(ct.kind === kind && ct.prompt_id === msg.prompt_id)
        ),
      };
    }

    case 'task.err':
      return {
        ...view,
        messages: view.messages.concat([{
          role: 'error',
          text: 'Ошибка остановки задачи: ' + (msg.error || 'неизвестная ошибка'),
        }]),
      };

    case 'prompt.err':
      return {
        ...view,
        messages: view.messages.concat([{
          role: 'error',
          text: 'Ошибка ответа на запрос: ' + (msg.error || 'неизвестная ошибка'),
        }]),
      };

    case 'task.ok':
    case 'prompt.ok':
      // Ack: карточку убирает settled-событие, а не подтверждение отправки.
      return view;

    default:
      return view;
  }
}

// --- связка браузера ---------------------------------------------------------

if (typeof window !== 'undefined' && typeof document !== 'undefined') {
  startApp();
}

function startApp() {
  const $ = (id) => document.getElementById(id);
  const store = makeClientStore(window.localStorage);

  const state = {
    ws: null,
    attempt: 0,
    rec: null, // сохранённая запись {server, token, device_id, device_name}
    reconnectTimer: 0,
    reqSeq: 0,
    view: initialView(),
    sessionsRequested: false,
  };

  // --- экраны и статус ---

  function showScreen(name) {
    for (const s of ['pair', 'chat', 'sessions']) {
      $('screen-' + s).hidden = s !== name;
    }
    $('tabs').hidden = name === 'pair';
  }

  function setStatus(text, cls) {
    const el = $('conn-status');
    el.textContent = text;
    el.className = cls || 'muted';
  }

  function showPairError(text) {
    showScreen('pair');
    setStatus('нет соединения');
    const el = $('pair-err');
    el.textContent = text;
    el.hidden = false;
  }

  // --- сопряжение ---

  function onPairOK(msg) {
    state.rec = {
      server: state.rec.server,
      token: msg.token,
      device_id: msg.device_id,
      device_name: state.rec.device_name,
    };
    store.save(state.rec);
    state.attempt = 0;
    showScreen('chat');
    setStatus('подключено', 'ok');
  }

  // --- аутентификация и переподключение ---

  function connect(rec) {
    if (!rec || !rec.token) {
      showScreen('pair');
      return;
    }
    clearTimeout(state.reconnectTimer);
    if (state.ws) {
      const old = state.ws;
      old.onclose = old.onopen = old.onerror = old.onmessage = null;
      try { old.close(); } catch { /* соединение уже мертво */ }
    }
    const ws = new WebSocket(wsURLFor(rec.server));
    state.ws = ws;
    ws.onopen = () => {
      ws.send(JSON.stringify({ type: 'auth', token: rec.token }));
    };
    ws.onmessage = (ev) => {
      let msg;
      try { msg = JSON.parse(ev.data); } catch { return; }
      handleServerMessage(msg);
    };
    ws.onclose = () => {
      if (state.ws !== ws) return;
      setStatus('переподключение…');
      state.attempt += 1;
      state.reconnectTimer = setTimeout(() => {
        const cur = store.load() || state.rec;
        if (cur) connect(cur);
        else showScreen('pair');
      }, nextBackoffMs(state.attempt));
    };
    ws.onerror = () => { /* закрытие обработает onclose */ };
  }

  function handleServerMessage(msg) {
    switch (msg.type) {
      case 'pair.ok':
        onPairOK(msg);
        break;
      case 'pair.err':
        showPairError(msg.error || 'сервер отклонил код сопряжения');
        break;
      case 'auth.ok':
        state.attempt = 0;
        showScreen('chat');
        setStatus('подключено', 'ok');
        requestAgents();
        resyncOpenSession(); // этап 4: показать пропущенное за время обрыва
        break;
      case 'auth.err': {
        const action = authErrAction(msg.error, store);
        if (action === 'pairing') {
          state.rec = null;
          showPairError(msg.error === 'токен отозван'
            ? 'Сервер отозвал это устройство. Введите новый код.'
            : 'Неверный токен. Введите код сопряжения заново.');
        } else {
          showPairError(msg.error || 'Ошибка аутентификации');
        }
        break;
      }
      case 'server.url':
      case 'tunnel.url': {
        // Сервер сменил адрес (запущен туннель) — переподключаемся по новому.
        // Если адрес не изменился, соединение не трогаем: сервер присылает
        // tunnel.url при каждом подключении, и безусловное переподключение
        // давало бы бесконечный луп (v1 этап 4 «Устойчивость»).
        const res = resolveTunnelURL(state.rec ? state.rec.server : '', msg.url);
        if (!res.reconnect) break;
        if (state.rec) {
          state.rec = { ...state.rec, server: res.server };
          store.save(state.rec);
        }
        setStatus('туннель: ' + res.server + ' — переподключение…');
        connect(state.rec || { server: res.server, token: '' });
        break;
      }
      case 'agents.list': {
        state.view = applyServerMessage(state.view, msg);
        renderAgents();
        if (!state.sessionsRequested) {
          state.sessionsRequested = true;
          requestSessions($('agent-select').value);
        }
        break;
      }

      case 'sessions.list':
      case 'history.sessions':
        state.view = applyServerMessage(state.view, msg);
        renderSessions();
        break;

      case 'history.messages':
        state.view = applyServerMessage(state.view, msg);
        renderMessages();
        break;

      case 'chat.delta':
        state.view = applyServerMessage(state.view, msg);
        renderMessages();
        break;

      case 'chat.done':
        state.view = applyServerMessage(state.view, msg);
        renderMessages();
        requestSessions($('agent-select').value); // список сессий мог пополниться
        break;

      case 'chat.err': {
        state.view = applyServerMessage(state.view, msg);
        renderMessages();
        const lastMsg = state.view.messages[state.view.messages.length - 1];
        if (lastMsg && lastMsg.role === 'error') {
          const errEl = $('chat-err');
          errEl.textContent = lastMsg.text;
          errEl.hidden = false;
        }
        break;
      }

      case 'approval.request':
      case 'clarify.request':
      case 'approval.settled':
      case 'clarify.settled':
      case 'task.err':
      case 'prompt.err':
        // Hearth v1, этап 5: карточки контроля и ошибки ack'ов.
        state.view = applyServerMessage(state.view, msg);
        renderMessages();
        break;

      default:
        // device.revoke.* и прочие — в PWA не отображаются.
        break;
    }
  }

  function requestAgents() {
    if (!state.ws || state.ws.readyState !== 1) return;
    state.reqSeq += 1;
    state.ws.send(JSON.stringify({ type: 'agents.list', req_id: 'r' + state.reqSeq }));
  }

  // --- чат и сессии (задача 4) -----------------------------------------------

  function nextReqId() {
    state.reqSeq += 1;
    return 'r' + state.reqSeq;
  }

  function send(msg) {
    if (!state.ws || state.ws.readyState !== 1) return false;
    state.ws.send(JSON.stringify(msg));
    return true;
  }

  function requestSessions(agent) {
    send({ type: 'sessions.list', req_id: nextReqId(), agent: agent || '' });
  }

  function renderAgents() {
    const sel = $('agent-select');
    const prev = sel.value;
    sel.innerHTML = '';
    for (const a of state.view.agents) {
      const opt = document.createElement('option');
      opt.value = a.id;
      opt.textContent = a.name + (a.status && a.status !== 'online' ? ' (' + a.status + ')' : '');
      sel.appendChild(opt);
    }
    if (prev && state.view.agents.some((a) => a.id === prev)) sel.value = prev;
  }

  function renderMessages() {
    const box = $('messages');
    box.innerHTML = '';
    for (const m of state.view.messages) {
      const div = document.createElement('div');
      div.className = m.role === 'user' ? 'msg user'
        : m.role === 'error' ? 'msg assistant err'
        : 'msg assistant';
      const role = document.createElement('span');
      role.className = 'role';
      role.textContent = m.role === 'user' ? 'Вы' : m.role === 'error' ? 'Ошибка' : 'Ассистент';
      div.appendChild(role);
      div.appendChild(document.createTextNode(m.text));
      box.appendChild(div);
    }
    box.scrollTop = box.scrollHeight;
    renderControls();
    // Кнопка «Остановить» видна, пока открыт поток чата (Hearth v1, этап 5).
    $('btn-stop').hidden = !state.view.stream;
  }

  // Карточки контроля (Hearth v1, этап 5): подтверждение действия — кнопки
  // каждого варианта ответа; вопрос агента — с пометкой «ответьте на ПК»
  // (v1 не отвечает на вопросы с телефона).
  function renderControls() {
    const box = $('controls');
    box.innerHTML = '';
    const controls = state.view.controls || [];
    box.hidden = controls.length === 0;
    for (const ct of controls) {
      const card = document.createElement('div');
      card.className = 'control-card';
      const head = document.createElement('div');
      head.className = 'role';
      head.textContent = ct.kind === 'approval'
        ? 'Подтверждение действия'
        : 'Вопрос агента';
      card.appendChild(head);
      if (ct.kind === 'approval') {
        const body = document.createElement('div');
        body.className = 'control-body';
        body.textContent = ct.command
          ? ct.command + (ct.description ? ' — ' + ct.description : '')
          : ct.description;
        card.appendChild(body);
        const actions = document.createElement('div');
        actions.className = 'control-actions';
        for (const ch of ct.choices || []) {
          const btn = document.createElement('button');
          btn.type = 'button';
          btn.className = ch === 'deny' ? 'secondary danger' : 'secondary';
          btn.textContent = ch;
          btn.addEventListener('click', () => {
            send({
              type: 'approval.respond',
              req_id: nextReqId(),
              agent: state.view.agentId || $('agent-select').value,
              session_id: ct.session_id,
              prompt_id: ct.prompt_id,
              execution_generation: ct.generation,
              choice: ch,
            });
          });
          actions.appendChild(btn);
        }
        card.appendChild(actions);
      } else {
        const body = document.createElement('div');
        body.className = 'control-body';
        body.textContent = ct.question || '';
        card.appendChild(body);
        if ((ct.choices || []).length) {
          const opts = document.createElement('div');
          opts.className = 'muted';
          opts.textContent = 'Варианты: ' + ct.choices.join(', ');
          card.appendChild(opts);
        }
        const note = document.createElement('div');
        note.className = 'muted';
        note.textContent = 'Ответьте на ПК — с телефона v1 не отвечает на вопросы.';
        card.appendChild(note);
      }
      box.appendChild(card);
    }
  }

  function renderSessions() {
    const list = $('session-list');
    list.innerHTML = '';
    $('sessions-empty').hidden = state.view.sessions.length > 0;
    for (const s of state.view.sessions) {
      const li = document.createElement('li');
      const title = document.createElement('div');
      title.textContent = s.title || s.id;
      const meta = document.createElement('div');
      meta.className = 'meta';
      meta.textContent = s.updated_at || s.created_at || '';
      li.appendChild(title);
      li.appendChild(meta);
      li.addEventListener('click', () => openSession(s.id, $('agent-select').value));
      list.appendChild(li);
    }
  }

  function openSession(sessionId, agentId) {
    state.view = { ...state.view, sessionId, agentId: agentId || null, messages: [], stream: null };
    renderMessages();
    send({ type: 'history.messages', req_id: nextReqId(), session_id: sessionId, agent: agentId });
    showScreen('chat');
  }

  // После переподключения: если сессия была открыта, перечитываем её историю
  // с сервера — сообщения, пришедшие во время обрыва, появятся в чате
  // (v1 этап 4 «Устойчивость»: «телефон заново открывает сессию и показывает
  // пропущенное»).
  function resyncOpenSession() {
    if (!needsHistoryResync(state.view)) return;
    send({
      type: 'history.messages',
      req_id: nextReqId(),
      session_id: state.view.sessionId,
      agent: state.view.agentId || '',
    });
  }

  // --- форма сопряжения ---

  $('pair-form').addEventListener('submit', (ev) => {
    ev.preventDefault();
    const server = normalizeServerInput($('in-server').value);
    const code = $('in-code').value.trim();
    const deviceName = $('in-device-name').value.trim() || 'устройство';
    $('pair-err').hidden = true;
    if (!server) {
      showPairError('Неверный адрес сервера.');
      return;
    }
    if (!code) {
      showPairError('Введите код сопряжения.');
      return;
    }
    state.rec = { server, token: '', device_id: '', device_name: deviceName };
    setStatus('сопряжение…');
    const ws = new WebSocket(wsURLFor(server));
    state.ws = ws;
    ws.onopen = () => {
      ws.send(JSON.stringify({ type: 'pair', code, device_name: deviceName }));
    };
    ws.onmessage = (ev) => {
      let msg;
      try { msg = JSON.parse(ev.data); } catch { return; }
      if (msg.type !== 'pair.ok' && msg.type !== 'pair.err') return;
      state.ws = null;
      try { ws.close(); } catch { /* не критично */ }
      if (msg.type === 'pair.ok') {
        onPairOK(msg);
        connect(store.load());
      } else {
        showPairError(msg.error || 'сервер отклонил код сопряжения');
      }
    };
    ws.onerror = () => {};
    ws.onclose = () => {
      if (state.ws !== ws) return;
      state.ws = null;
      if ($('screen-pair').hidden) showPairError('Сервер недоступен.');
    };
  });

  // --- авто-сопряжение из QR (Hearth v1, этап 6) ---

  // Сканер QR открывает приложение с фрагментом #code=***: сервер — текущий
  // origin, одно сканирование заменяет ручной ввод. Фрагмент затем затирается,
  // чтобы перезагрузка не сопряжала заново.
  function autoPair(code) {
    showScreen('pair');
    $('pair-err').hidden = true;
    const deviceName = 'телефон';
    state.rec = { server: location.origin, token: '', device_id: '', device_name: deviceName };
    setStatus('сопряжение…');
    const ws = new WebSocket(wsURLFor(location.origin));
    state.ws = ws;
    ws.onopen = () => {
      ws.send(JSON.stringify({ type: 'pair', code, device_name: deviceName }));
    };
    ws.onmessage = (ev) => {
      let msg;
      try { msg = JSON.parse(ev.data); } catch { return; }
      if (msg.type !== 'pair.ok' && msg.type !== 'pair.err') return;
      state.ws = null;
      try { ws.close(); } catch { /* не критично */ }
      scrubPairHash();
      if (msg.type === 'pair.ok') {
        onPairOK(msg);
        connect(store.load());
      } else {
        showPairError(msg.error || 'сервер отклонил код сопряжения');
      }
    };
    ws.onerror = () => {};
    ws.onclose = () => {
      if (state.ws !== ws) return;
      state.ws = null;
      if ($('screen-pair').hidden) showPairError('Сервер недоступен.');
    };
  }

  function scrubPairHash() {
    try {
      history.replaceState(null, '', location.pathname + location.search);
    } catch { /* не критично */ }
  }

  // --- вкладки ---

  $('tab-chat').addEventListener('click', () => showScreen('chat'));
  $('tab-sessions').addEventListener('click', () => showScreen('sessions'));

  // Смена агента: открытая сессия принадлежит другому агенту, поэтому
  // открываем новый чат и перечитываем список сессий нового агента.
  $('agent-select').addEventListener('change', () => {
    state.view = { ...initialView(), agents: state.view.agents };
    $('chat-err').hidden = true;
    renderMessages();
    requestSessions($('agent-select').value);
  });

  // --- отправка сообщения и новый чат (задача 4) -----------------------------

  $('chat-form').addEventListener('submit', (ev) => {
    ev.preventDefault();
    const text = $('chat-input').value.trim();
    if (!text) return;
    const agent = $('agent-select').value;
    if (!agent) {
      const errEl = $('chat-err');
      errEl.textContent = 'Нет ни одного агента — дождитесь подключения агента.';
      errEl.hidden = false;
      return;
    }
    $('chat-err').hidden = true;
    state.reqSeq += 1;
    const reqId = 'c' + state.reqSeq;
    // Агент запоминается в представлении: нужен, чтобы после переподключения
    // перечитать историю с агента (транскрипт Hermes), а не из стора (этап 4).
    state.view = { ...beginChat(state.view, reqId, text), agentId: agent };
    $('chat-input').value = '';
    renderMessages();
    send({ type: 'chat.send', req_id: reqId, agent, session_id: state.view.sessionId || '', text });
  });

  // Остановка задачи (Hearth v1, этап 5): task.stop прерывает текущий ход
  // агента. Кнопка видна, пока открыт поток чата (см. renderMessages).
  $('btn-stop').addEventListener('click', () => {
    const agent = state.view.agentId || $('agent-select').value;
    if (!agent) return;
    send({
      type: 'task.stop',
      req_id: nextReqId(),
      agent,
      session_id: state.view.sessionId || '',
    });
  });

  $('btn-new-chat').addEventListener('click', () => {
    state.view = { ...initialView(), agents: state.view.agents, sessions: state.view.sessions };
    $('chat-err').hidden = true;
    renderMessages();
    showScreen('chat');
  });

  // Периодическое обновление статусов агентов, пока соединение установлено.
  setInterval(() => {
    if (state.ws && state.ws.readyState === 1) requestAgents();
  }, 10000);

  // --- QR-сканер (BarcodeDetector, если доступен) ---

  async function startScan() {
    const area = $('qr-scan-area');
    const video = $('qr-video');
    const errEl = $('qr-scan-err');
    area.hidden = false;
    errEl.hidden = true;
    let stream;
    try {
      stream = await navigator.mediaDevices.getUserMedia({
        video: { facingMode: 'environment' },
      });
      video.srcObject = stream;
      await video.play();
    } catch {
      area.hidden = true;
      errEl.textContent = 'Камера недоступна — введите код вручную.';
      errEl.hidden = false;
      return;
    }
    const detector = new window.BarcodeDetector({ formats: ['qr_code'] });
    const tick = async () => {
      if (area.hidden) {
        stream.getTracks().forEach((t) => t.stop());
        return;
      }
      try {
        const codes = await detector.detect(video);
        for (const c of codes) {
          const r = parsePairLink(c.rawValue);
          if (r.ok) {
            $('in-server').value = r.server;
            $('in-code').value = r.code;
            area.hidden = true;
            stream.getTracks().forEach((t) => t.stop());
            return;
          }
        }
      } catch { /* кадр не распознан — ждём следующий */ }
      requestAnimationFrame(tick);
    };
    requestAnimationFrame(tick);
  }

  if ('BarcodeDetector' in window && navigator.mediaDevices) {
    const btnScan = $('btn-scan');
    btnScan.hidden = false;
    btnScan.addEventListener('click', startScan);
  }

  // --- запуск ---

  // Hearth v1, этап 6: сканирование QR открывает приложение с #code=*** —
  // авто-сопряжение одним сканированием; без фрагмента — обычный сценарий
  // (сохранённая учётка или ручное сопряжение).
  const hashCode = extractHashParam(location.hash, 'code');
  if (hashCode) {
    autoPair(hashCode);
  } else {
    const saved = store.load();
    if (saved && saved.token) {
      state.rec = saved;
      showScreen('chat');
      setStatus('подключение…');
      connect(saved);
    } else {
      showScreen('pair');
    }
  }
}
