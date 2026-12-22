// Тесты PWA-клиента (фаза 4). Запуск: node --test из корня репозитория.
// Покрывают чистое ядро app.js: разбор hearth://-ссылок, backoff, хранилище,
// реакция на отзыв токена. DOM-логика проверяется вручную (ручная памятка).
import { test } from 'node:test';
import assert from 'node:assert/strict';
import {
  parseHearthURI,
  nextBackoffMs,
  makeClientStore,
  STORAGE_KEY,
  authErrAction,
  wsURLFor,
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