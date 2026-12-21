import {hideToastsAll} from '../modules/toast.ts';
import {isSafeNotificationUrl, showForegroundNotification} from './notification.ts';

afterEach(() => {
  hideToastsAll();
  for (const el of document.querySelectorAll('.toastify')) el.remove();
  vi.restoreAllMocks();
});

test('isSafeNotificationUrl accepts only single-leading-slash paths', () => {
  expect(isSafeNotificationUrl('/owner/repo/issues/1#issuecomment-2')).toBe(true);
  expect(isSafeNotificationUrl('//evil.example/path')).toBe(false);
  expect(isSafeNotificationUrl('https://evil.example/path')).toBe(false);
  expect(isSafeNotificationUrl(['javascript', 'alert(1)'].join(':'))).toBe(false);
  expect(isSafeNotificationUrl('')).toBe(false);
});

test('renders escaped foreground toast when visible and deduplicates by tag', {concurrent: false}, () => {
  vi.spyOn(document, 'visibilityState', 'get').mockReturnValue('visible');

  showForegroundNotification({
    title: 'owner/repo #1 <img src=x onerror=alert(1)>',
    body: 'alice: hello <script>bad()</script>',
    url: '/owner/repo/issues/1',
    tag: 'test-dedup-tag',
    source: 'issue',
  });
  showForegroundNotification({
    title: 'owner/repo #1',
    body: 'duplicate',
    url: '/owner/repo/issues/1',
    tag: 'test-dedup-tag',
    source: 'issue',
  });

  const toasts = document.querySelectorAll('.toast-notification');
  expect(toasts).toHaveLength(1);
  const link = toasts[0].querySelector<HTMLAnchorElement>('.toast-notification-link')!;
  expect(link.getAttribute('href')).toBe('/owner/repo/issues/1');
  expect(toasts[0].querySelector('script')).toBeNull();
  expect(toasts[0].querySelector('img')).toBeNull();
  expect(toasts[0].querySelector('.toast-notification-title')!.textContent).toContain('<img src=x onerror=alert(1)>');
  expect(toasts[0].querySelector('.toast-notification-body')!.textContent).toContain('<script>bad()</script>');
});

test('omits link for unsafe URLs and skips when tab is hidden', {concurrent: false}, () => {
  const visSpy = vi.spyOn(document, 'visibilityState', 'get').mockReturnValue('hidden');
  showForegroundNotification({
    title: 'Hidden',
    body: 'Should not appear',
    url: '/owner/repo/issues/2',
    tag: 'hidden-tag',
    source: 'pull',
  });
  expect(document.querySelectorAll('.toast-notification')).toHaveLength(0);

  visSpy.mockReturnValue('visible');
  showForegroundNotification({
    title: 'Unsafe',
    body: 'No link',
    url: ['javascript', 'alert(1)'].join(':'),
    tag: 'unsafe-url-tag',
    source: 'repository',
  });
  const toast = document.querySelector('.toast-notification')!;
  expect(toast).toBeTruthy();
  expect(toast.querySelector('a')).toBeNull();
});
