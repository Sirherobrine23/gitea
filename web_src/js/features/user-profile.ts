import {registerGlobalInitFunc} from '../modules/observer.ts';

export type TimeDiffLabels = {
  sameTime: string;
  ahead: string;
  behind: string;
};

export function getTimezoneOffsetMinutes(timeZone: string, date: Date): number | null {
  try {
    const parts = new Intl.DateTimeFormat('en-US', {
      timeZone,
      year: 'numeric',
      month: '2-digit',
      day: '2-digit',
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
      hourCycle: 'h23',
    }).formatToParts(date);
    const map = new Map(parts.map((part) => [part.type, part.value]));
    const asUTC = Date.UTC(
      Number(map.get('year')),
      Number(map.get('month')) - 1,
      Number(map.get('day')),
      Number(map.get('hour')),
      Number(map.get('minute')),
      Number(map.get('second')),
    );
    return Math.round((asUTC - date.getTime()) / 60000);
  } catch {
    return null;
  }
}

export function formatUtcOffset(offsetMinutes: number): string {
  const sign = offsetMinutes < 0 ? '-' : '+';
  const abs = Math.abs(offsetMinutes);
  const hours = String(Math.floor(abs / 60)).padStart(2, '0');
  const minutes = String(abs % 60).padStart(2, '0');
  return `UTC ${sign}${hours}:${minutes}`;
}

export function formatTimeDifference(diffMinutes: number, labels: TimeDiffLabels): string {
  if (diffMinutes === 0) return labels.sameTime;
  const abs = Math.abs(diffMinutes);
  const hours = Math.floor(abs / 60);
  const minutes = abs % 60;
  let duration: string;
  if (hours > 0 && minutes > 0) {
    duration = `${hours}h ${minutes}m`;
  } else if (hours > 0) {
    duration = `${hours}h`;
  } else {
    duration = `${minutes}m`;
  }
  const template = diffMinutes > 0 ? labels.ahead : labels.behind;
  return template.replace('%s', () => duration);
}

export function formatProfileLocalTime(
  timeZone: string,
  date: Date,
  viewerOffsetMinutes: number,
  labels: TimeDiffLabels,
): string | null {
  const targetOffsetMinutes = getTimezoneOffsetMinutes(timeZone, date);
  if (targetOffsetMinutes === null) return null;

  const localTime = new Intl.DateTimeFormat(undefined, {
    timeZone,
    hour: '2-digit',
    minute: '2-digit',
    hourCycle: 'h23',
  }).format(date);
  const utcOffset = formatUtcOffset(targetOffsetMinutes);
  const diffText = formatTimeDifference(targetOffsetMinutes - viewerOffsetMinutes, labels);
  return `${localTime} (${utcOffset}) - ${diffText}`;
}

export function getSupportedTimezones(): Array<string> {
  if (typeof Intl.supportedValuesOf === 'function') {
    try {
      return Intl.supportedValuesOf('timeZone');
    } catch {
      // fall through to minimal fallback
    }
  }
  return ['UTC'];
}

export function initUserProfile() {
  registerGlobalInitFunc('initUserProfileLocalTime', (el: HTMLElement) => {
    const timeZone = el.getAttribute('data-timezone')!;
    const textEl = el.querySelector<HTMLElement>('.user-profile-local-time-text')!;
    const labels: TimeDiffLabels = {
      sameTime: el.getAttribute('data-text-same-time')!,
      ahead: el.getAttribute('data-text-ahead')!,
      behind: el.getAttribute('data-text-behind')!,
    };

    let timer: ReturnType<typeof setInterval>;
    const update = () => {
      if (!el.isConnected) {
        clearInterval(timer);
        return;
      }
      const now = new Date();
      const formatted = formatProfileLocalTime(timeZone, now, -now.getTimezoneOffset(), labels);
      if (formatted) {
        textEl.textContent = formatted;
      }
    };

    timer = setInterval(update, 30000);
    update();
  });
}
