// Hearth PWA — service worker (фаза 4, задача 2).
//
// Стратегия: shell-first для ресурсов приложения /app/*, только сеть для
// /ws и /api/* (живые данные и токены — никогда не кэшируются).
'use strict';

const CACHE = 'hearth-shell-v1';

// Shell-ресурсы, кэшируемые при установке.
const SHELL = [
  '/app/',
  '/app/index.html',
  '/app/app.js',
  '/app/style.css',
  '/app/manifest.webmanifest',
  '/app/icon-192.png',
  '/app/icon-512.png',
];

self.addEventListener('install', (event) => {
  event.waitUntil(
    caches.open(CACHE)
      .then((cache) => cache.addAll(SHELL))
      .then(() => self.skipWaiting())
  );
});

self.addEventListener('activate', (event) => {
  event.waitUntil(
    caches.keys()
      .then((keys) => Promise.all(
        keys.filter((k) => k !== CACHE).map((k) => caches.delete(k))
      ))
      .then(() => self.clients.claim())
  );
});

self.addEventListener('fetch', (event) => {
  const req = event.request;
  if (req.method !== 'GET') return;

  const url = new URL(req.url);
  if (url.origin !== self.location.origin) return;

  // /ws и /api/* — только сеть, без кэша (живые данные, токены).
  if (url.pathname === '/ws' || url.pathname.startsWith('/api/')) return;

  // Кэшируем только shell-ресурсы PWA.
  if (url.pathname !== '/app' && !url.pathname.startsWith('/app/')) return;

  event.respondWith(
    caches.match(req).then((cached) => {
      const network = fetch(req).then((resp) => {
        if (resp.ok) {
          const copy = resp.clone();
          caches.open(CACHE).then((cache) => cache.put(req, copy));
        }
        return resp;
      }).catch(() => cached);
      return cached || network;
    })
  );
});