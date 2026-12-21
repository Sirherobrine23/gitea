import {GET} from '../modules/fetch.ts';
import {toggleElem, createElementFromHTML} from '../utils/dom.ts';
import {onUserEvent} from '../modules/worker.ts';
import {showInfoToast} from '../modules/toast.ts';
import {html, htmlRaw} from '../utils/html.ts';
import type {NotificationEventData} from '../types.ts';
import type {SvgName} from '../svg.ts';

const {appSubUrl, notificationSettings} = window.config;
const notificationDedupWindowMs = 10_000;
const recentNotificationTags = new Map<string, number>();
let notificationSequenceNumber = 0;

export function isSafeNotificationUrl(url: string): boolean {
  return url.startsWith('/') && !url.startsWith('//');
}

function notificationIcon(source: string): SvgName {
  switch (source) {
    case 'issue':
      return 'octicon-issue-opened';
    case 'pull':
      return 'octicon-git-pull-request';
    case 'repository':
      return 'octicon-repo';
    default:
      return 'octicon-bell';
  }
}

export function showForegroundNotification(data: NotificationEventData): void {
  if (document.visibilityState !== 'visible') return;
  if (!data.isTest && data.tag) {
    const now = Date.now();
    if (recentNotificationTags.size > 64) {
      for (const [tag, ts] of recentNotificationTags) {
        if (now - ts >= notificationDedupWindowMs) recentNotificationTags.delete(tag);
      }
    }
    const prev = recentNotificationTags.get(data.tag);
    if (prev !== undefined && now - prev < notificationDedupWindowMs) return;
    recentNotificationTags.set(data.tag, now);
  }

  const innerHtml = html`<div class="toast-notification-title">${data.title}</div><div class="toast-notification-body">${data.body}</div>`;
  const contentHtml = isSafeNotificationUrl(data.url) ?
    html`<a class="toast-notification-link muted tw-block" href="${data.url}">${htmlRaw(innerHtml)}</a>` :
    innerHtml;

  showInfoToast(contentHtml, {
    useHtmlBody: true,
    icon: notificationIcon(data.source),
    gravity: 'top',
    position: 'right',
    duration: 6000,
    preventDuplicates: data.tag || true,
    className: 'toast-info toast-notification',
  });
}

async function receiveUpdateCount(count: number) {
  toggleElem('.notification_count', count !== 0);
  for (const el of document.querySelectorAll('.notification_count')) {
    el.textContent = String(count);
  }
  await updateNotificationTable();
}

export function initNotificationCount() {
  if (!document.querySelector('.notification_count')) return;

  const startPeriodicPoller = (timeout: number, lastCount?: number) => {
    if (timeout <= 0 || !Number.isFinite(timeout)) return;
    lastCount = lastCount ?? getCurrentCount();
    setTimeout(async () => {
      await updateNotificationCountWithCallback(startPeriodicPoller, timeout, lastCount);
    }, timeout);
  };

  let pollerStarted = false;
  onUserEvent('notification-count', (msg) => { receiveUpdateCount(msg.eventData.count) }); // no await
  onUserEvent('notification', (msg) => { showForegroundNotification(msg.eventData) });
  onUserEvent('worker-attached', () => { updateNotificationCount(); updateNotificationTable() }); // no await
  onUserEvent('worker-unavailable', () => {
    if (pollerStarted) return;
    pollerStarted = true;
    startPeriodicPoller(notificationSettings.MinTimeout);
  });
}

function getCurrentCount() {
  return Number(document.querySelector('.notification_count')!.textContent ?? '0');
}

async function updateNotificationCountWithCallback(callback: (timeout: number, newCount: number) => void, timeout: number, lastCount: number) {
  const currentCount = getCurrentCount();
  if (lastCount !== currentCount) {
    callback(notificationSettings.MinTimeout, currentCount);
    return;
  }

  const newCount = await updateNotificationCount();
  let needsUpdate = false;

  if (lastCount !== newCount) {
    needsUpdate = true;
    timeout = notificationSettings.MinTimeout;
  } else if (timeout < notificationSettings.MaxTimeout) {
    timeout += notificationSettings.TimeoutStep;
  }

  callback(timeout, newCount);
  if (needsUpdate) {
    await updateNotificationTable();
  }
}

async function updateNotificationTable() {
  const notificationDiv = document.querySelector('#notification_div');
  if (!notificationDiv) return;

  try {
    const params = new URLSearchParams(window.location.search);
    params.set('div-only', 'true');
    params.set('sequence-number', String(++notificationSequenceNumber));
    const response = await GET(`${appSubUrl}/notifications?${params.toString()}`);

    if (!response.ok) {
      throw new Error('Failed to fetch notification table');
    }

    const data = await response.text();
    const el = createElementFromHTML(data);
    if (parseInt(el.getAttribute('data-sequence-number')!) === notificationSequenceNumber) {
      notificationDiv.outerHTML = data;
    }
  } catch (error) {
    console.error(error);
  }
}

async function updateNotificationCount(): Promise<number> {
  try {
    const response = await GET(`${appSubUrl}/notifications/new`);

    if (!response.ok) {
      throw new Error('Failed to fetch notification count');
    }

    const data = await response.json();

    toggleElem('.notification_count', data.new !== 0);

    for (const el of document.querySelectorAll('.notification_count')) {
      el.textContent = String(data.new);
    }

    return data.new as number;
  } catch (error) {
    console.error(error);
    return 0;
  }
}
