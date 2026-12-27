import {
  formatProfileLocalTime,
  formatTimeDifference,
  formatUtcOffset,
  getTimezoneOffsetMinutes,
} from './user-profile.ts';

const labels = {
  sameTime: 'same time',
  ahead: '%s ahead',
  behind: '%s behind',
};

test('formatUtcOffset', () => {
  expect(formatUtcOffset(0)).toBe('UTC +00:00');
  expect(formatUtcOffset(-180)).toBe('UTC -03:00');
  expect(formatUtcOffset(330)).toBe('UTC +05:30');
});

test('formatTimeDifference', () => {
  expect(formatTimeDifference(0, labels)).toBe('same time');
  expect(formatTimeDifference(120, labels)).toBe('2h ahead');
  expect(formatTimeDifference(-180, labels)).toBe('3h behind');
  expect(formatTimeDifference(330, labels)).toBe('5h 30m ahead');
  expect(formatTimeDifference(-45, labels)).toBe('45m behind');
});

test('formatProfileLocalTime', () => {
  const ref = new Date('2026-12-27T20:09:00Z');
  expect(getTimezoneOffsetMinutes('America/Sao_Paulo', ref)).toBe(-180);
  expect(getTimezoneOffsetMinutes('Invalid/Zone', ref)).toBeNull();

  expect(formatProfileLocalTime('America/Sao_Paulo', ref, -180, labels)).toBe('17:09 (UTC -03:00) - same time');
  expect(formatProfileLocalTime('Asia/Tokyo', ref, -180, labels)).toBe('05:09 (UTC +09:00) - 12h ahead');
  expect(formatProfileLocalTime('America/Sao_Paulo', ref, 0, labels)).toBe('17:09 (UTC -03:00) - 3h behind');
  expect(formatProfileLocalTime('Asia/Kolkata', ref, 0, labels)).toBe('01:39 (UTC +05:30) - 5h 30m ahead');
  expect(formatProfileLocalTime('Invalid/Zone', ref, 0, labels)).toBeNull();
});
