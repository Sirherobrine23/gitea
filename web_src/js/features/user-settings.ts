import {createElementFromAttrs, toggleElem} from '../utils/dom.ts';
import {initDropdown} from '../modules/dropdown.ts';
import {registerGlobalInitFunc} from '../modules/observer.ts';
import {formatUtcOffset, getSupportedTimezones, getTimezoneOffsetMinutes} from './user-profile.ts';

function initProfileTimezonePicker(elForm: HTMLFormElement) {
  const dropdownEl = elForm.querySelector<HTMLElement>('#profile-timezone-dropdown');
  if (!dropdownEl) return;

  const menuEl = dropdownEl.querySelector<HTMLElement>('.menu')!;
  const initialTimezone = dropdownEl.getAttribute('data-initial-timezone') ?? '';
  const now = new Date();

  const entries = getSupportedTimezones().map((tz) => {
    const offset = getTimezoneOffsetMinutes(tz, now) ?? 0;
    return {
      tz,
      offset,
      label: `(${formatUtcOffset(offset)}) ${tz}`,
    };
  });
  entries.sort((a, b) => a.offset - b.offset || a.tz.localeCompare(b.tz));

  menuEl.replaceChildren(
    ...entries.map((entry) => createElementFromAttrs('div', {class: 'item', 'data-value': entry.tz}, entry.label)),
  );

  const dropdown = initDropdown(dropdownEl);
  dropdown.refreshItems();
  if (initialTimezone) {
    dropdown.setValue(initialTimezone);
  }

  const detectButton = elForm.querySelector<HTMLButtonElement>('#detect-timezone-button');
  detectButton?.addEventListener('click', () => {
    const browserTz = new Intl.DateTimeFormat().resolvedOptions().timeZone;
    if (!browserTz) return;
    if (entries.every((entry) => entry.tz !== browserTz)) {
      const offset = getTimezoneOffsetMinutes(browserTz, new Date()) ?? 0;
      menuEl.prepend(createElementFromAttrs('div', {class: 'item', 'data-value': browserTz}, `(${formatUtcOffset(offset)}) ${browserTz}`));
      dropdown.refreshItems();
    }
    dropdown.pickValue(browserTz);
  });
}

export function initUserSettings() {
  registerGlobalInitFunc('initUserSettingsForm', (elForm: HTMLFormElement) => {
    const usernameInput = elForm.querySelector<HTMLInputElement>('input[name=name]')!;
    usernameInput.addEventListener('input', () => {
      const prompt = elForm.querySelector('#name-change-prompt')!;
      const promptRedirect = elForm.querySelector('#name-change-redirect-prompt')!;
      const showPrompt = usernameInput.value.toLowerCase() !== usernameInput.getAttribute('data-name')!.toLowerCase();
      toggleElem(prompt, showPrompt);
      toggleElem(promptRedirect, showPrompt);
    });
    initProfileTimezonePicker(elForm);
  });
}
