import type {NotificationEventData} from './types.ts';

const sw = self as unknown as ServiceWorkerGlobalScope;

function resolveSameOriginUrl(rawUrl: string | undefined): string {
  const fallback = `${sw.location.origin}/`;
  if (!rawUrl || !URL.canParse(rawUrl, sw.location.origin)) return fallback;
  const parsed = new URL(rawUrl, sw.location.origin);
  if (parsed.origin !== sw.location.origin) return fallback;
  if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') return fallback;
  return parsed.href;
}

sw.addEventListener('install', () => {
  sw.skipWaiting();
});

sw.addEventListener('activate', (event: ExtendableEvent) => {
  event.waitUntil(sw.clients.claim());
});

sw.addEventListener('push', (event: PushEvent) => {
  let payload: Partial<NotificationEventData> = {};
  if (event.data) {
    try {
      payload = event.data.json() as Partial<NotificationEventData>;
    } catch {
      payload = {title: 'Gitea', body: event.data.text()};
    }
  }

  event.waitUntil((async () => {
    const windowClients = await sw.clients.matchAll({type: 'window', includeUncontrolled: true});
    const hasFocusedVisibleWindow = windowClients.some((client) => client.visibilityState === 'visible' && client.focused);
    // Safari/WebKit revokes push subscriptions after silent pushes, so always show OS notifications there.
    const isAppleWebKit = navigator.userAgent.includes('AppleWebKit') && !/Chrome|Chromium|Edg|Firefox|OPR/.test(navigator.userAgent);
    if (!payload.isTest && payload.foregroundEnabled !== false && hasFocusedVisibleWindow && !isAppleWebKit) {
      return;
    }

    await sw.registration.showNotification(payload.title || 'Gitea', {
      body: payload.body || '',
      icon: payload.icon || undefined,
      badge: payload.icon || undefined,
      tag: payload.tag || undefined,
      data: {url: payload.url || '/'},
    });
  })());
});

sw.addEventListener('notificationclick', (event: NotificationEvent) => {
  event.notification.close();
  const targetUrl = resolveSameOriginUrl((event.notification.data as {url?: string} | null)?.url);

  event.waitUntil((async () => {
    const windowClients = await sw.clients.matchAll({type: 'window', includeUncontrolled: true});
    const exactMatch = windowClients.find((client) => client.url === targetUrl);
    if (exactMatch) {
      await exactMatch.focus();
      return;
    }
    const existing = windowClients[0];
    if (existing) {
      try {
        await existing.focus();
        await existing.navigate(targetUrl);
        return;
      } catch {
        // Fall back to opening a new window when navigate is rejected
      }
    }
    await sw.clients.openWindow(targetUrl);
  })());
});
