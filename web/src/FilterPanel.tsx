import { useEffect, useRef, useState, type KeyboardEvent, type MutableRefObject, type RefObject } from "react";
import { Checkbox, Layer, RadioButton, RadioButtonGroup } from "@carbon/react";
import { TextInput } from "./fields";
import { DateRange, type PickerHandle } from "./DateRange";
import { shiftDay } from "./format";
import { presetOf, presetRange, presets, type Preset } from "./datePresets";
import { filterText } from "./filterText";
import { t } from "./i18n";
import { parseQuery, setToken, type TokenKey } from "./searchSyntax";
import { md, useMediaQuery } from "./breakpoints";
import type { FilterField, FocusRequest } from "./SearchFilters";

/**
 * Maximum block size in px for an overflowing filter form inside its popover,
 * or null when the form fits inside [minTop, viewportHeight] as placed
 * (pklnx/archivum#309, pklnx/archivum#323).
 *
 * Measuring from start = max(minTop, top, anchorTop) keeps centered side
 * placements (left/right) from pushing above minTop or oscillating between
 * capped and uncapped when a banner lowers the filter button.
 */
export function popoverHeightCap(
  top: number,
  naturalHeight: number,
  viewportHeight: number,
  gap = 8,
  minTop = 0,
  anchorTop = top,
  capped = false,
): number | null {
  if (viewportHeight <= 0 || naturalHeight <= 0) return null;
  const start = Math.max(minTop, top, anchorTop);
  if (capped ? start + naturalHeight <= viewportHeight : top >= minTop && top + naturalHeight <= viewportHeight) return null;
  return Math.max(0, Math.floor(viewportHeight - start - gap));
}

interface Props {
  /** The base of the field ids. */
  id: string;
  /** The button that opens the popover; its top bounds side placements (#323). */
  anchor?: RefObject<HTMLElement | null>;
  query: string;
  setQuery: (q: string) => void;
  group: boolean;
  setGroup: (on: boolean) => void;
  focus?: FocusRequest;
  onFocused?: (n: number) => void;
  /**
   * Set while the form is mounted: whether its calendar is open right now.
   * The popover ignores its close requests while it is (App.tsx).
   */
  calendarOpen: MutableRefObject<() => boolean>;
}

/**
 * The filter form in the filter button's popover (#286), a lazy chunk of its
 * own: it is mounted only while the popover is open. The fields edit the
 * prefix tokens in the search text, so both stay in sync; attachment names
 * (attachment:) are typed only.
 *
 * The date range is the shared DateRange with an inclusive end (Since /
 * Until); the search keeps the exclusive before: = end + 1 day. The presets
 * only fill after: and before:. The selected one follows the search, except
 * that Custom stays selected once it was chosen or the range was edited by
 * hand, until the form closes.
 *
 * A focus request moves focus to one field once the form is there, or
 * right away when it already is; onFocused then acknowledges it.
 */
export function FilterPanel({ id, anchor, query, setQuery, group, setGroup, focus, onFocused, calendarOpen }: Props) {
  const ft = filterText();
  const p = parseQuery(query);
  const set = (key: TokenKey, value: string) => setQuery(setToken(query, key, value));
  const setRange = (after: string, before: string) => setQuery(setToken(setToken(query, "after", after), "before", before));
  const [custom, setCustom] = useState(false);
  const selected: Preset = custom ? "custom" : presetOf(p.after, p.before, new Date());
  const wide = useMediaQuery(md);
  const picker = useRef<PickerHandle | null>(null);
  const fieldId = (field: FilterField) => `${id}-${field}`;

  // The live state, read when the popover is asked to close: a calendar
  // destroyed with the form never reports its close.
  useEffect(() => {
    calendarOpen.current = () => !!picker.current?.calendar?.isOpen;
    return () => {
      calendarOpen.current = () => false;
    };
  }, [calendarOpen]);

  const formRef = useRef<HTMLDivElement | null>(null);
  // Cap and scroll .search-filters when it overflows [minTop, viewportHeight]
  // (pklnx/archivum#309, pklnx/archivum#323). Wait two animation frames uncapped
  // on mount and resize so Floating UI measures the natural height and can flip
  // placement (e.g. de-DE 1280x500 to right-start) before any cap is applied.
  useEffect(() => {
    const form = formRef.current;
    const popover = form?.closest<HTMLElement>(".filter-popover__content");
    if (!form || !popover) return;
    const applyCap = () => {
      const minTop = document.querySelector(".cds--header")?.getBoundingClientRect().bottom ?? 0;
      const anchorTop = anchor?.current?.getBoundingClientRect().top;
      const capped = form.classList.contains("search-filters--scroll");
      const cap = popoverHeightCap(
        form.getBoundingClientRect().top,
        form.scrollHeight,
        document.documentElement.clientHeight,
        8,
        minTop,
        anchorTop,
        capped,
      );
      form.classList.toggle("search-filters--scroll", cap !== null);
      if (cap === null) form.style.removeProperty("--filter-max-block-size");
      else form.style.setProperty("--filter-max-block-size", `${cap}px`);
    };
    const revealFocused = () => {
      if (!form.classList.contains("search-filters--scroll")) return;
      const target = document.activeElement;
      if (!target || !form.contains(target)) return;
      const item = (target.closest(".cds--form-item") ?? target).getBoundingClientRect();
      const box = form.getBoundingClientRect();
      if (item.bottom > box.bottom) form.scrollTop += item.bottom - box.bottom + 8;
      else if (item.top < box.top) form.scrollTop -= box.top - item.top + 8;
    };
    let raf = 0;
    let moFrame = 0;
    let settling = false;
    let kept = 0;
    const settle = () => {
      if (!settling) kept = form.scrollTop;
      settling = true;
      form.classList.remove("search-filters--scroll");
      form.style.removeProperty("--filter-max-block-size");
      cancelAnimationFrame(raf);
      raf = requestAnimationFrame(() => {
        raf = requestAnimationFrame(() => {
          settling = false;
          applyCap();
          form.scrollTop = kept;
          revealFocused();
        });
      });
    };
    // Defer style-mutation re-checks to an animation frame: Floating UI writes
    // the popover's style during a ResizeObserver delivery, and resizing the
    // observed element synchronously triggers a WebKit ResizeObserver loop error.
    const mo = new MutationObserver(() => {
      cancelAnimationFrame(moFrame);
      moFrame = requestAnimationFrame(() => {
        if (!settling) applyCap();
      });
    });
    mo.observe(popover, { attributes: true, attributeFilter: ["style"] });
    window.addEventListener("resize", settle);
    settle();
    return () => {
      cancelAnimationFrame(raf);
      cancelAnimationFrame(moFrame);
      mo.disconnect();
      window.removeEventListener("resize", settle);
    };
  }, [anchor]);

  const request = focus?.n ?? 0;
  const field = focus?.field;
  const acknowledge = useRef(onFocused);
  acknowledge.current = onFocused;
  // After the commit, so the fields are mounted (no timers). The popover is
  // position: fixed and Carbon places it only after this commit, so focusing
  // must not scroll the document (#135).
  useEffect(() => {
    if (!request || !field) return;
    document.getElementById(`${id}-${field}`)?.focus({ preventScroll: true });
    acknowledge.current?.(request);
  }, [request, field, id]);

  const choose = (preset: Preset) => {
    if (preset === "custom") {
      setCustom(true);
      document.getElementById(fieldId("after"))?.focus();
      return;
    }
    setCustom(false);
    const r = presetRange(preset, new Date());
    setRange(r.after, r.before);
  };

  // One Escape closes an open calendar, the next one the popover: Carbon
  // only hides the calendar on Escape in its field and lets the key on to
  // the popover. (On a calendar day flatpickr handles Escape itself.)
  const onKeyDownCapture = (e: KeyboardEvent) => {
    const calendar = picker.current?.calendar;
    if (e.key === "Escape" && calendar?.isOpen) {
      e.preventDefault();
      calendar.close();
    }
  };

  const text = (key: "from" | "to", label: string) => (
    <TextInput id={fieldId(key)} size="sm" labelText={label} value={p[key]} onChange={(e) => set(key, e.target.value)} />
  );
  return (
    // A layer up from the list, so the fields contrast with the popover.
    <Layer ref={formRef} role="group" aria-label={t.filters} className="search-filters" onKeyDownCapture={onKeyDownCapture}>
      {text("from", t.from)}
      {text("to", t.toOrCc)}
      <RadioButtonGroup
        legendText={t.dateRange}
        name={`${id}-preset`}
        orientation={wide ? "horizontal" : "vertical"}
        valueSelected={selected}
        onChange={(v) => choose(v as Preset)}
      >
        {presets.map((preset) => (
          <RadioButton key={preset} id={`${id}-preset-${preset}`} labelText={ft.presets[preset]} value={preset} />
        ))}
      </RadioButtonGroup>
      <DateRange
        ids={{ start: fieldId("after"), end: fieldId("before") }}
        labels={{ start: ft.since, end: ft.until }}
        size="sm"
        start={p.after}
        end={p.before ? shiftDay(p.before, -1) : ""}
        pickerRef={picker}
        openStart
        onChange={(after, last) => {
          setCustom(true);
          setRange(after, last ? shiftDay(last, 1) : "");
        }}
      />
      <Checkbox id={fieldId("has")} labelText={t.hasAttachment} checked={p.hasAttachment} onChange={(_, { checked }) => set("has", checked ? "attachment" : "")} />
      <Checkbox id={fieldId("group")} labelText={t.groupByConversation} checked={group} onChange={(_, { checked }) => setGroup(checked)} />
    </Layer>
  );
}
