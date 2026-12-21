import {POST} from '../modules/fetch.ts';
import {showErrorToast, showSuccessToast, showWarningToast} from '../modules/toast.ts';
import {toggleElem} from '../utils/dom.ts';
import {decodeURLEncodedBase64, encodeURLEncodedBase64} from '../utils.ts';

const {appSubUrl} = window.config;

async function sha256Hex(text: string): Promise<string> {
  const digest = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(text));
  return Array.from(new Uint8Array(digest), (b) => b.toString(16).padStart(2, '0')).join('');
}

function setStatusBanner(el: HTMLElement, text: string, level: 'info' | 'warning' | 'negative') {
  el.classList.remove('info', 'warning', 'negative', 'tw-hidden');
  el.classList.add(level);
  el.textContent = text;
}

function highlightCurrentDevice(container: HTMLElement, endpointHash: string | null) {
  for (const item of container.querySelectorAll<HTMLElement>('.item[data-endpoint-hash]')) {
    const badge = item.querySelector('.push-current-device-badge')!;
    toggleElem(badge, endpointHash !== null && item.getAttribute('data-endpoint-hash') === endpointHash);
  }
}

async function getCurrentSubscription(swUrl: string, swScope: string): Promise<PushSubscription | null> {
  const reg = await navigator.serviceWorker.getRegistration(swScope);
  if (!reg) return null;
  if (reg.active?.scriptURL && !reg.active.scriptURL.endsWith(swUrl)) {
    return null;
  }
  return await reg.pushManager.getSubscription();
}

export function initBrowserPushSettings() {
  const container = document.querySelector<HTMLElement>('#browser-push-settings');
  if (!container) return;

  const statusEl = container.querySelector<HTMLElement>('#push-status-message')!;
  const deviceNameInput = container.querySelector<HTMLInputElement>('#push-device-name')!;
  const subscribeBtn = container.querySelector<HTMLButtonElement>('#push-subscribe-btn')!;
  const unsubscribeBtn = container.querySelector<HTMLButtonElement>('#push-unsubscribe-btn')!;
  const testBtn = container.querySelector<HTMLButtonElement>('#push-test-btn')!;

  const vapidPublicKey = container.getAttribute('data-vapid-public-key')!;
  const swUrl = container.getAttribute('data-sw-url')!;
  const swScope = container.getAttribute('data-sw-scope')!;
  const msg = (name: string) => container.getAttribute(`data-msg-${name}`)!;

  if (!window.isSecureContext) {
    setStatusBanner(statusEl, msg('error-insecure'), 'warning');
    subscribeBtn.disabled = true;
    return;
  }
  if (!('serviceWorker' in navigator) || !('PushManager' in window) || !('Notification' in window)) {
    setStatusBanner(statusEl, msg('error-unsupported'), 'warning');
    subscribeBtn.disabled = true;
    return;
  }

  const refreshState = async () => {
    const sub = await getCurrentSubscription(swUrl, swScope);
    if (sub) {
      const endpointHash = await sha256Hex(sub.endpoint);
      const isRegisteredOnServer = Boolean(container.querySelector(`.item[data-endpoint-hash="${CSS.escape(endpointHash)}"]`));
      if (isRegisteredOnServer) {
        setStatusBanner(statusEl, msg('status-enabled'), 'info');
        toggleElem(subscribeBtn, false);
        toggleElem(unsubscribeBtn, true);
        highlightCurrentDevice(container, endpointHash);
        return;
      }
    }
    toggleElem(subscribeBtn, true);
    toggleElem(unsubscribeBtn, false);
    highlightCurrentDevice(container, null);
    if (Notification.permission === 'denied') {
      setStatusBanner(statusEl, msg('error-denied'), 'negative');
      subscribeBtn.disabled = true;
    } else {
      setStatusBanner(statusEl, msg('status-disabled'), 'info');
      subscribeBtn.disabled = false;
    }
  };

  refreshState();

  const subscribe = async () => {
    subscribeBtn.disabled = true;
    try {
      const permission = await Notification.requestPermission();
      if (permission !== 'granted') {
        await refreshState();
        return;
      }

      await navigator.serviceWorker.register(swUrl, {scope: swScope});
      const registration = await navigator.serviceWorker.ready;
      let subscription = await registration.pushManager.getSubscription();
      const existingKey = subscription?.options.applicationServerKey;
      if (subscription && existingKey && encodeURLEncodedBase64(new Uint8Array(existingKey)) !== vapidPublicKey) {
        await subscription.unsubscribe();
        subscription = null;
      }
      if (!subscription) {
        subscription = await registration.pushManager.subscribe({
          userVisibleOnly: true,
          applicationServerKey: new Uint8Array(decodeURLEncodedBase64(vapidPublicKey)),
        });
      }

      const p256dh = subscription.getKey('p256dh');
      const auth = subscription.getKey('auth');
      if (!p256dh || !auth) {
        throw new Error('missing push subscription keys');
      }

      const resp = await POST(`${appSubUrl}/user/settings/notifications/push/subscribe`, {
        data: {
          endpoint: subscription.endpoint,
          p256dh: encodeURLEncodedBase64(new Uint8Array(p256dh)),
          auth: encodeURLEncodedBase64(new Uint8Array(auth)),
          deviceName: deviceNameInput.value.trim(),
        },
      });
      if (!resp.ok) {
        showErrorToast(msg('error-subscribe'));
        return;
      }
      window.location.reload();
    } catch (err) {
      console.error('push subscribe failed', err);
      showErrorToast(msg('error-subscribe'));
    } finally {
      subscribeBtn.disabled = false;
    }
  };

  const unsubscribe = async () => {
    unsubscribeBtn.disabled = true;
    try {
      const sub = await getCurrentSubscription(swUrl, swScope);
      if (sub) {
        const resp = await POST(`${appSubUrl}/user/settings/notifications/push/unsubscribe`, {
          data: {endpoint: sub.endpoint},
        });
        if (!resp.ok) {
          showErrorToast(msg('error-unsubscribe'));
          return;
        }
        await sub.unsubscribe();
      }
      window.location.reload();
    } catch (err) {
      console.error('push unsubscribe failed', err);
      showErrorToast(msg('error-unsubscribe'));
    } finally {
      unsubscribeBtn.disabled = false;
    }
  };

  const sendTest = async () => {
    testBtn.disabled = true;
    try {
      const resp = await POST(`${appSubUrl}/user/settings/notifications/push/test`);
      if (!resp.ok) {
        showErrorToast(window.config.i18n.error_occurred);
        return;
      }
      const data = await resp.json() as {foregroundSent: boolean, pushSent: number, pushFailed: number};
      if (data.pushFailed > 0) {
        showWarningToast(msg('test-partial-failure').replace('%d', () => String(data.pushFailed)));
      } else if (data.foregroundSent || data.pushSent > 0) {
        showSuccessToast(msg('test-sent'));
      } else {
        showWarningToast(msg('test-none'));
      }
    } catch (err) {
      console.error('push test failed', err);
      showErrorToast(window.config.i18n.error_occurred);
    } finally {
      testBtn.disabled = false;
    }
  };

  subscribeBtn.addEventListener('click', (e) => {
    e.preventDefault();
    subscribe();
  });
  unsubscribeBtn.addEventListener('click', (e) => {
    e.preventDefault();
    unsubscribe();
  });
  testBtn.addEventListener('click', (e) => {
    e.preventDefault();
    sendTest();
  });
}
