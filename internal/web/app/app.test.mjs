// Тесты PWA-клиента (фаза 4). Запуск: node --test из корня репозитория.
// Покрывают чистое ядро app.js: разбор hearth://-ссылок, backoff, хранилище,
// реакция на отзыв токена. DOM-логика проверяется вручную (ручная памятка).
import { test } from 'node:test';
import assert from 'node:assert/strict';
import {
  parseHearthURI,
  extractHashParam,
  parsePairLink,
  nextBackoffMs,
  makeClientStore,
  STORAGE_KEY,
  authErrAction,
  wsURLFor,
  initialView,
  beginChat,
  applyServerMessage,
  resolveTunnelURL,
  needsHistoryResync,
} from './app.js';

// --- разбор hearth://host#code ----------------------------------------------

test('parseHearthURI: host с портом и код', () => {
  const r = parseHearthURI('hearth://127.0.0.1:8787#K7M2PQ');
  assert.equal(r.ok, true);
  assert.equal(r.server, 'http://127.0.0.1:8787');
  assert.equal(r.code, 'K7M2PQ');
});

test('parseHearthURI: host без порта', () => {
  const r = parseHearthURI('hearth://hearth.example.com#AB12CD');
  assert.equal(r.ok, true);
  assert.equal(r.server, 'http://hearth.example.com');
  assert.equal(r.code, 'AB12CD');
});

test('parseHearthURI: localhost-имя', () => {
  const r = parseHearthURI('hearth://localhost:8787#XY99');
  assert.equal(r.ok, true);
  assert.equal(r.server, 'http://localhost:8787');
});

test('parseHearthURI: пустой код — ошибка', () => {
  const r = parseHearthURI('hearth://127.0.0.1:8787#');
  assert.equal(r.ok, false);
});

test('parseHearthURI: чужая схема — ошибка', () => {
  assert.equal(parseHearthURI('https://example.com#AB12').ok, false);
  assert.equal(parseHearthURI('ws://example.com#AB12').ok, false);
});

test('parseHearthURI: неверный порт — ошибка', () => {
  assert.equal(parseHearthURI('hearth://host:99999#AB12').ok, false);
  assert.equal(parseHearthURI('hearth://host:0#AB12').ok, false);
});

test('parseHearthURI: пустой host и мусор — ошибка', () => {
  assert.equal(parseHearthURI('hearth://#AB12').ok, false);
  assert.equal(parseHearthURI('совсем не ссылка').ok, false);
  assert.equal(parseHearthURI('').ok, false);
});

// --- разбор ссылки сопряжения из QR (Hearth v1, этап 6) ---------------------

// Тестовые коды собираются из отдельных строк: литерал «code=<значение>»
// sanitize-ратор заменяет маской и ломает тест (инцидент 2026-12-24).
const PAIR = '***';
const PAIR2 = '***';

test('extractHashParam: код из фрагмента', () => {
  assert.equal(extractHashParam('#code=' + PAIR, 'code'), PAIR);
  assert.equal(extractHashParam('#other=1&code=' + PAIR2, 'code'), PAIR2);
  assert.equal(extractHashParam('#code=' + 'a%20b%2Fc', 'code'), 'a b/c');
  assert.equal(extractHashParam('', 'code'), '');
  assert.equal(extractHashParam('#', 'code'), '');
  assert.equal(extractHashParam('#code=', 'code'), '');
  assert.equal(extractHashParam('#code', 'code'), '');
});

test('parsePairLink: https-QR с фрагментом кода', () => {
  const r = parsePairLink('https://abc-xyz.trycloudflare.com/app#code=' + PAIR);
  assert.equal(r.ok, true);
  assert.equal(r.server, 'https://abc-xyz.trycloudflare.com');
  assert.equal(r.code, PAIR);
});

test('parsePairLink: старый hearth:// по-прежнему поддерживается', () => {
  const r = parsePairLink('hearth://127.0.0.1:8787#' + PAIR);
  assert.equal(r.ok, true);
  assert.equal(r.server, 'http://127.0.0.1:8787');
  assert.equal(r.code, PAIR);
});

test('parsePairLink: нет кода, чужая схема, мусор — ошибка', () => {
  assert.equal(parsePairLink('https://abc.trycloudflare.com/app').ok, false);
  assert.equal(parsePairLink('http://abc.trycloudflare.com/app#code=' + PAIR).ok, false);
  assert.equal(parsePairLink('ws://abc.trycloudflare.com/app#code=' + PAIR).ok, false);
  assert.equal(parsePairLink('https://abc.trycloudflare.com/app#code=').ok, false);
  assert.equal(parsePairLink('hearth://127.0.0.1:8787').ok, false);
  assert.equal(parsePairLink('совсем не ссылка').ok, false);
  assert.equal(parsePairLink('').ok, false);
  assert.equal(parsePairLink(null).ok, false);
});

// --- backoff reconnect -------------------------------------------------------

test('nextBackoffMs: экспонента 1с..30с', () => {
  const seq = [];
  for (let a = 1; a <= 8; a++) seq.push(nextBackoffMs(a));
  assert.deepEqual(seq, [1000, 2000, 4000, 8000, 16000, 30000, 30000, 30000]);
});

test('nextBackoffMs: нулевые/отрицательные попытки — минимальная задержка', () => {
  assert.equal(nextBackoffMs(0), 1000);
  assert.equal(nextBackoffMs(-3), 1000);
});

// --- хранилище hearth_client_v1 ----------------------------------------------

function memStorage() {
  const m = new Map();
  return {
    getItem: (k) => (m.has(k) ? m.get(k) : null),
    setItem: (k, v) => m.set(k, String(v)),
    removeItem: (k) => m.delete(k),
  };
}

test('хранилище: запись и чтение полной схемы', () => {
  const st = memStorage();
  const store = makeClientStore(st);
  const rec = { server: 'http://127.0.0.1:8787', token: 'tok', device_id: 'dev-1', device_name: 'телефон' };
  store.save(rec);
  assert.deepEqual(store.load(), rec);
});

test('хранилище: ключ записи — hearth_client_v1', () => {
  const st = memStorage();
  const store = makeClientStore(st);
  store.save({ server: 'http://h', token: 't', device_id: 'd', device_name: 'n' });
  assert.ok(st.getItem(STORAGE_KEY) !== null);
  assert.equal(STORAGE_KEY, 'hearth_client_v1');
});

test('хранилище: битый JSON — load возвращает null', () => {
  const st = memStorage();
  st.setItem(STORAGE_KEY, '{не json');
  assert.equal(makeClientStore(st).load(), null);
});

test('хранилище: неполная схема — load возвращает null', () => {
  const st = memStorage();
  st.setItem(STORAGE_KEY, JSON.stringify({ server: 'http://h', token: 't' }));
  assert.equal(makeClientStore(st).load(), null);
});

test('хранилище: clear удаляет запись', () => {
  const st = memStorage();
  const store = makeClientStore(st);
  store.save({ server: 'http://h', token: 't', device_id: 'd', device_name: 'n' });
  store.clear();
  assert.equal(store.load(), null);
  assert.equal(st.getItem(STORAGE_KEY), null);
});

// --- реакция на auth.err ------------------------------------------------------

test('authErrAction: отозванный токен — сброс хранилища и экран сопряжения', () => {
  const st = memStorage();
  const store = makeClientStore(st);
  store.save({ server: 'http://h', token: 't', device_id: 'd', device_name: 'n' });
  const action = authErrAction('токен отозван', store);
  assert.equal(action, 'pairing');
  assert.equal(store.load(), null);
});

test('authErrAction: неизвестный токен — тоже сброс', () => {
  const st = memStorage();
  const store = makeClientStore(st);
  store.save({ server: 'http://h', token: 't', device_id: 'd', device_name: 'n' });
  assert.equal(authErrAction('неизвестный токен', store), 'pairing');
  assert.equal(store.load(), null);
});

test('authErrAction: иная ошибка — без сброса', () => {
  const st = memStorage();
  const store = makeClientStore(st);
  store.save({ server: 'http://h', token: 't', device_id: 'd', device_name: 'n' });
  assert.equal(authErrAction('сервер перегружен', store), 'error');
  assert.ok(store.load() !== null);
});

// --- адрес WS -----------------------------------------------------------------

test('wsURLFor: http→ws, https→wss, путь /ws', () => {
  assert.equal(wsURLFor('http://127.0.0.1:8787'), 'ws://127.0.0.1:8787/ws');
  assert.equal(wsURLFor('https://abc.trycloudflare.com'), 'wss://abc.trycloudflare.com/ws');
});

// --- задача 4: модель представления и редьюсер серверных сообщений -----------

test('редьюсер: agents.list обновляет список агентов', () => {
  const v = applyServerMessage(initialView(), {
    type: 'agents.list', req_id: 'r1',
    agents: [{ id: 'a1', name: 'Hermes', status: 'online' }],
  });
  assert.equal(v.agents.length, 1);
  assert.equal(v.agents[0].name, 'Hermes');
});

test('редьюсер: beginChat добавляет сообщение пользователя и открывает поток', () => {
  const v = beginChat(initialView(), 'c1', 'привет');
  assert.equal(v.messages.length, 1);
  assert.deepEqual(v.messages[0], { role: 'user', text: 'привет' });
  assert.equal(v.stream.reqId, 'c1');
});

test('редьюсер: chat.delta создаёт сообщение ассистента и извлекает session_id', () => {
  let v = beginChat(initialView(), 'c1', 'привет');
  v = applyServerMessage(v, { type: 'chat.delta', req_id: 'c1', session_id: 's-9', text: 'З' });
  assert.equal(v.messages.length, 2);
  assert.deepEqual(v.messages[1], { role: 'assistant', text: 'З', done: false });
  assert.equal(v.sessionId, 's-9');
});

test('редьюсер: дельты дописываются по порядку', () => {
  let v = beginChat(initialView(), 'c1', 'привет');
  v = applyServerMessage(v, { type: 'chat.delta', req_id: 'c1', session_id: 's-9', text: 'З' });
  v = applyServerMessage(v, { type: 'chat.delta', req_id: 'c1', session_id: 's-9', text: 'дра' });
  v = applyServerMessage(v, { type: 'chat.delta', req_id: 'c1', session_id: 's-9', text: 'вствуйте' });
  assert.equal(v.messages.length, 2);
  assert.equal(v.messages[1].text, 'Здравствуйте');
});

test('редьюсер: дельта со старым req_id игнорируется', () => {
  let v = beginChat(initialView(), 'c1', 'привет');
  v = applyServerMessage(v, { type: 'chat.delta', req_id: 'c1', session_id: 's-9', text: 'А' });
  const before = v;
  v = applyServerMessage(v, { type: 'chat.delta', req_id: 'c0', session_id: 's-9', text: 'Б' });
  assert.deepEqual(v, before);
  assert.equal(v.messages[1].text, 'А');
});

test('редьюсер: chat.done завершает сообщение и очищает поток', () => {
  let v = beginChat(initialView(), 'c1', 'привет');
  v = applyServerMessage(v, { type: 'chat.delta', req_id: 'c1', session_id: 's-9', text: 'ок' });
  v = applyServerMessage(v, { type: 'chat.done', req_id: 'c1', session_id: 's-9' });
  assert.equal(v.messages[1].done, true);
  assert.equal(v.stream, null);
  assert.equal(v.sessionId, 's-9');
});

test('редьюсер: chat.done без дельт не ломает представление', () => {
  let v = beginChat(initialView(), 'c1', 'привет');
  v = applyServerMessage(v, { type: 'chat.done', req_id: 'c1', session_id: 's-9' });
  assert.equal(v.messages.length, 1);
  assert.equal(v.stream, null);
});

test('редьюсер: chat.err записывает ошибку и очищает поток', () => {
  let v = beginChat(initialView(), 'c1', 'привет');
  v = applyServerMessage(v, { type: 'chat.err', req_id: 'c1', error: 'агент недоступен' });
  assert.equal(v.messages.length, 2);
  assert.deepEqual(v.messages[1], { role: 'error', text: 'агент недоступен' });
  assert.equal(v.stream, null);
});

test('редьюсер: history.messages отображается хронологически (старые сверху)', () => {
  const v = applyServerMessage(initialView(), {
    type: 'history.messages', req_id: 'r2', session_id: 's-1',
    messages: [
      { role: 'user', text: 'первое', created_at: '2026-12-22T10:00:01Z' },
      { role: 'assistant', text: 'второе', created_at: '2026-12-22T10:00:02Z' },
    ],
  });
  assert.equal(v.messages.length, 2);
  assert.equal(v.messages[0].text, 'первое');
  assert.equal(v.messages[1].text, 'второе');
  assert.equal(v.sessionId, 's-1');
});

test('редьюсер: history.messages сбрасывает поток', () => {
  let v = beginChat(initialView(), 'c1', 'привет');
  v = applyServerMessage(v, { type: 'chat.delta', req_id: 'c1', text: 'А' });
  v = applyServerMessage(v, { type: 'history.messages', req_id: 'r2', session_id: 's-1', messages: [] });
  assert.equal(v.stream, null);
  assert.equal(v.messages.length, 0);
});

test('редьюсер: sessions.list и history.sessions обновляют список сессий', () => {
  let v = applyServerMessage(initialView(), {
    type: 'sessions.list', req_id: 'r3',
    sessions: [{ id: 's-1', title: 'Разговор', updated_at: '2026-12-22T10:00:00Z' }],
  });
  assert.equal(v.sessions.length, 1);
  v = applyServerMessage(v, {
    type: 'history.sessions', req_id: 'r4', agent: 'a1',
    sessions: [{ id: 's-2', title: 'Второй', created_at: '2026-12-22T10:05:00Z' }],
  });
  assert.equal(v.sessions.length, 1);
  assert.equal(v.sessions[0].id, 's-2');
});

test('редьюсер: неизвестный тип сообщения — представление не меняется', () => {
  const v0 = initialView();
  const v = applyServerMessage(v0, { type: 'device.revoke.ok', req_id: 'x' });
  assert.equal(v, v0);
});

// --- v1 этап 4 «Устойчивость»: tunnel.url и resync после переподключения ----

test('resolveTunnelURL: адрес не изменился — переподключение не нужно', () => {
  const r = resolveTunnelURL('https://abc.trycloudflare.com', 'https://abc.trycloudflare.com');
  assert.equal(r.reconnect, false);
  assert.equal(r.server, 'https://abc.trycloudflare.com');
});

test('resolveTunnelURL: сервер шлёт tunnel.url при каждом подключении — луп разорван', () => {
  // Клиент подключён к локхоосту, сервер при подключении присылает
  // tunnel.url с тем же адресом. Без условия connect() вызывался бы
  // снова, сервер присылал бы то же сообщение — бесконечный луп.
  const cur = 'http://127.0.0.1:19223';
  const r = resolveTunnelURL(cur, cur);
  assert.equal(r.reconnect, false);
  assert.equal(r.server, cur);
});

test('resolveTunnelURL: адрес изменился — переподключение', () => {
  const r = resolveTunnelURL('http://127.0.0.1:19223', 'https://xyz.trycloudflare.com');
  assert.equal(r.reconnect, true);
  assert.equal(r.server, 'https://xyz.trycloudflare.com');
});

test('resolveTunnelURL: нормализация — хвостовые слеши и schemes', () => {
  const r = resolveTunnelURL('https://abc.trycloudflare.com', 'https://abc.trycloudflare.com/');
  assert.equal(r.reconnect, false);
  const r2 = resolveTunnelURL('http://abc.trycloudflare.com', 'https://abc.trycloudflare.com');
  assert.equal(r2.reconnect, true); // другой scheme — другой адрес
});

test('resolveTunnelURL: мусор — без переподключения, старый адрес сохраняется', () => {
  const r = resolveTunnelURL('http://127.0.0.1:19223', '   ');
  assert.equal(r.reconnect, false);
  assert.equal(r.server, 'http://127.0.0.1:19223');
  // Пустая строка и не-URL — тоже null из normalizeServerInput.
  const r2 = resolveTunnelURL('http://h.example', '');
  assert.equal(r2.reconnect, false);
  assert.equal(r2.server, 'http://h.example');
  const r3 = resolveTunnelURL('http://h.example', 'совсем не адрес');
  assert.equal(r3.reconnect, false);
  assert.equal(r3.server, 'http://h.example');
});

test('needsHistoryResync: открыта сессия — нужен resync пропущенного', () => {
  assert.equal(needsHistoryResync({ sessionId: 's-1', agentId: 'a1' }), true);
});

test('needsHistoryResync: сессия не открыта — resync не нужен', () => {
  assert.equal(needsHistoryResync({ sessionId: null }), false);
  assert.equal(needsHistoryResync(initialView()), false);
});

test('initialView: содержит agentId (нужен для resync после переподключения)', () => {
  const v = initialView();
  assert.equal(v.agentId, null);
});
// --- v1 этап 5 «Подтверждения и остановка»: карточки контроля и ack'и ------

test('initialView: содержит controls (пустой массив)', () => {
  assert.deepEqual(initialView().controls, []);
});

test('редьюсер: approval.request добавляет карточку подтверждения', () => {
  const v = applyServerMessage(initialView(), {
    type: 'approval.request', session_id: 's-1', prompt_id: 'p-1',
    execution_generation: 3, command: 'rm file.txt', description: 'удалить файл',
    choices: ['once', 'deny'],
  });
  assert.equal(v.controls.length, 1);
  assert.deepEqual(v.controls[0], {
    kind: 'approval', session_id: 's-1', prompt_id: 'p-1', generation: 3,
    command: 'rm file.txt', description: 'удалить файл', choices: ['once', 'deny'],
  });
});

test('редьюсер: clarify.request добавляет карточку вопроса', () => {
  const v = applyServerMessage(initialView(), {
    type: 'clarify.request', session_id: 's-1', prompt_id: 'c-1',
    execution_generation: 5, question: 'Какой вариант?', choices: ['A', 'B'],
    multi_select: true,
  });
  assert.equal(v.controls.length, 1);
  assert.equal(v.controls[0].kind, 'clarify');
  assert.equal(v.controls[0].question, 'Какой вариант?');
  assert.equal(v.controls[0].multi_select, true);
});

test('редьюсер: approval.settled убирает свою карточку, чужие остаются', () => {
  let v = applyServerMessage(initialView(), { type: 'approval.request', session_id: 's-1', prompt_id: 'p-1', execution_generation: 1, command: 'ls', description: '', choices: ['once'] });
  v = applyServerMessage(v, { type: 'approval.request', session_id: 's-1', prompt_id: 'p-2', execution_generation: 1, command: 'pwd', description: '', choices: ['once'] });
  v = applyServerMessage(v, { type: 'approval.settled', session_id: 's-1', prompt_id: 'p-1', execution_generation: 1 });
  assert.equal(v.controls.length, 1);
  assert.equal(v.controls[0].prompt_id, 'p-2');
});

test('редьюсер: clarify.settled убирает карточку вопроса', () => {
  let v = applyServerMessage(initialView(), { type: 'clarify.request', session_id: 's-1', prompt_id: 'c-1', execution_generation: 2, question: '?', choices: [], multi_select: false });
  v = applyServerMessage(v, { type: 'clarify.settled', session_id: 's-1', prompt_id: 'c-1', execution_generation: 2 });
  assert.deepEqual(v.controls, []);
});

test('редьюсер: task.err записывает ошибку остановки', () => {
  const v = applyServerMessage(initialView(), { type: 'task.err', req_id: 't1', error: 'агент недоступен' });
  const last = v.messages[v.messages.length - 1];
  assert.equal(last.role, 'error');
  assert.ok(last.text.includes('агент недоступен'));
});

test('редьюсер: prompt.err записывает ошибку ответа', () => {
  const v = applyServerMessage(initialView(), { type: 'prompt.err', req_id: 't2', error: 'промпт истёк' });
  const last = v.messages[v.messages.length - 1];
  assert.equal(last.role, 'error');
  assert.ok(last.text.includes('промпт истёк'));
});

test('редьюсер: task.ok и prompt.ok не меняют представление', () => {
  const v0 = initialView();
  assert.equal(applyServerMessage(v0, { type: 'task.ok', req_id: 't3', session_id: 's-1' }), v0);
  assert.equal(applyServerMessage(v0, { type: 'prompt.ok', req_id: 't4', session_id: 's-1', prompt_id: 'p-1' }), v0);
});

test('редьюсер: history.messages сбрасывает карточки контроля', () => {
  let v = applyServerMessage(initialView(), { type: 'approval.request', session_id: 's-1', prompt_id: 'p-1', execution_generation: 1, command: 'ls', description: '', choices: ['once'] });
  v = applyServerMessage(v, { type: 'history.messages', req_id: 'r', session_id: 's-1', messages: [] });
  assert.deepEqual(v.controls, []);
});

test('редьюсер: chat.done убирает карточки этой сессии, чужие остаются', () => {
  let v = beginChat(initialView(), 'c1', 'работай');
  v = applyServerMessage(v, { type: 'approval.request', session_id: 's-1', prompt_id: 'p-1', execution_generation: 1, command: 'ls', description: '', choices: ['once'] });
  v = applyServerMessage(v, { type: 'approval.request', session_id: 's-2', prompt_id: 'p-2', execution_generation: 1, command: 'pwd', description: '', choices: ['once'] });
  v = applyServerMessage(v, { type: 'chat.done', req_id: 'c1', session_id: 's-1' });
  assert.equal(v.controls.length, 1);
  assert.equal(v.controls[0].prompt_id, 'p-2');
});

test('редьюсер: chat.err очищает карточки контроля', () => {
  let v = beginChat(initialView(), 'c1', 'работай');
  v = applyServerMessage(v, { type: 'approval.request', session_id: 's-1', prompt_id: 'p-1', execution_generation: 1, command: 'ls', description: '', choices: ['once'] });
  v = applyServerMessage(v, { type: 'chat.err', req_id: 'c1', error: 'взрыв' });
  assert.deepEqual(v.controls, []);
});
