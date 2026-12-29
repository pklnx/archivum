// What the UI says when an answer was too large for the server or left the
// folders out: the refusals in the user's language, "and n more" after the
// places of a message, and the hint in place of the folders. The texts stand
// here in both languages as they were agreed.
import { cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { Account, AccountsResponse, DeletionReview, Location, MessageDetail, RetentionRules, SharedAccount } from "./api";
import { getMessage, listAccounts, retryAfter } from "./api";
import { AccountsPage } from "./AccountsPage";
import { AuditorAccess, accountsText } from "./AuditorAccess";
import type { Grant } from "./auditorApi";
import { auditorTextFor } from "./auditorText";
import { applySettings, t } from "./i18n";
import { MessageView } from "./MessageView";
import { RetentionPage } from "./RetentionPage";
import { settingsText } from "./settingsText";
import { FolderTree } from "./Sidebar";
import { prune, useCollapsed } from "./sidebarState";
import { parseState } from "./urlState";

const texts = {
  en: {
    busy: "The server is busy. Try again in a moment.",
    tooLarge: "This is too large to show.",
    more: "and 1,500 more",
    folders: "Too many folders to show here.",
    choose: "Too many folders to list. You can only choose all folders here.",
    run: "Too many folders to list. The numbers are per account.",
    grant: "work (selected folders, too many to list)",
  },
  de: {
    busy: "Der Server ist ausgelastet. Versuche es gleich noch einmal.",
    tooLarge: "Das ist zu groß, um es zu zeigen.",
    more: "und 1.500 weitere",
    folders: "Zu viele Ordner, um sie hier zu zeigen.",
    choose: "Zu viele Ordner für eine Liste. Hier kannst du nur alle Ordner wählen.",
    run: "Zu viele Ordner für eine Liste. Die Zahlen gelten je Konto.",
    grant: "work (ausgewählte Ordner, zu viele für eine Liste)",
  },
};

const account = (more: Partial<Account> = {}): Account => ({
  name: "work", kind: "imap", enabled: true, removed: false, purging: false, purge: null, host: "imap.example.com", port: 993, tls: "tls",
  username: "u", includedFolders: [], excludedFolders: [], syncInterval: "default", folders: [], foldersOmitted: true, goneMessages: 0,
  lastReconciledAt: null, addresses: [], lastReceivedAt: null, fill: null, fills: [], firstReceived: null, sharedWith: [],
  sync: { state: "idle", lastRun: null, failureStreak: 0, failingSince: null, health: "ok", syncEvery: "6h0m0s", nextAt: null }, ...more,
});
const shared: SharedAccount = { key: "anna/team", name: "team", owner: "anna", kind: "imap", enabled: true, removed: false, folders: [], foldersOmitted: true };
const data = (accounts: Account[], others: SharedAccount[] = []): AccountsResponse => ({
  accounts, shared: others, manage: true, syncInterval: "6h0m0s", syncIntervalMin: "5m0s", reconcileInterval: "", alertAfter: 3, smtp: { auth: "off" },
});

const json = (v: unknown, status = 200) => new Response(JSON.stringify(v), { status, headers: { "Content-Type": "application/json" } });
let answer: (url: string) => Response | undefined;

beforeEach(() => {
  answer = () => undefined;
  vi.spyOn(globalThis, "fetch").mockImplementation(async (url) => answer(String(url)) ?? new Response(null, { status: 204 }));
});
afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
  localStorage.clear();
  applySettings({ language: "en", locale: "en" });
  window.history.replaceState(null, "", "/");
});

function accountsPage(query: string, d: AccountsResponse) {
  window.history.replaceState(null, "", query);
  render(<AccountsPage accounts={{ data: d, error: "", reload: () => {} }} admin={false} renamed={() => {}} showGone={() => {}} showAccount={() => {}} />);
}

/** The value of a tile on an account's page. */
const tile = (label: string) => screen.getByText(label, { selector: "dt" }).nextElementSibling!.textContent;

describe.each(["en", "de"] as const)("a large answer (%s)", (lang) => {
  const want = texts[lang];
  beforeEach(() => applySettings({ language: lang, locale: lang }));

  it("says that the server is busy", async () => {
    answer = () => json({ error: "the server is busy", code: "answers_busy", retryAfter: 5 }, 429);
    const err: unknown = await listAccounts().catch((e: unknown) => e);
    expect((err as Error).message).toBe(want.busy);
    // Not a login limit: no "too many attempts".
    expect(retryAfter(err)).toBeNull();
  });

  it("says that an answer is too large", async () => {
    answer = () => json({ error: "the answer is too large", code: "answer_too_large" }, 500);
    await expect(getMessage("a")).rejects.toThrow(want.tooLarge);
  });

  it("counts the places of a message that are not listed", async () => {
    const place: Location = {
      account: "work", owner: null, folder: "INBOX", uid: 7, flags: [], internalDate: null, superseded: false, goneAt: null,
      lastSeenAt: "2026-10-01T10:00:00Z", envelope: null, filled: false, fill: null, import: null, retainUntil: null,
    };
    let total = 1501;
    answer = (url) =>
      url.endsWith("/conversation")
        ? json({ messages: [], total: 0, truncated: false })
        : json({
            id: "a", size: 1, subject: "Offer", from: "sam@example.org", sentAt: null, sortAt: "2026-10-01T09:00:00Z", hasAttachment: false,
            messageId: "", to: "", cc: "", dateHeader: "", text: "", hasHtml: false, truncated: false, parts: [], locations: [place],
            locationsTotal: total, retainUntil: null, remoteImagesRefused: false,
          } satisfies MessageDetail);
    const details = async () => {
      render(<MessageView id="a" open={() => {}} />);
      await screen.findByRole("heading", { name: "Offer" });
      if (!screen.queryByText(t.foundIn)) fireEvent.click(screen.getByRole("button", { name: t.details }));
      return screen.getByText(t.foundIn).nextElementSibling!;
    };
    expect((await details()).lastElementChild!.textContent).toBe(want.more);
    cleanup();
    total = 1;
    expect((await details()).childElementCount).toBe(1);
  });

  it("has the hint in place of the folders in the folder tree", () => {
    const d = data([account()], [shared]);
    const select = vi.fn();
    function Tree() {
      return <FolderTree state={{ ...parseState(""), account: "work" }} accounts={{ data: d, error: "", reload: () => {} }} select={select} show={() => {}} collapsed={useCollapsed("alex", d)} />;
    }
    render(<Tree />);
    const hints = screen.getAllByRole("treeitem", { name: want.folders });
    expect(hints).toHaveLength(2);
    fireEvent.click(hints[1]!.querySelector(".cds--tree-node__label")!);
    expect(select).toHaveBeenCalledWith("anna/team", "");
    expect(screen.queryByRole("treeitem", { name: t.allFolders })).toBeNull();
  });

  it("has the hint and no numbers on the account's page", () => {
    accountsPage("/?view=accounts&id=work", data([account()]));
    expect(screen.getByText(want.folders)).toBeTruthy();
    expect(tile(t.messages)).toBe("–");
    expect(tile(settingsText().foldersArchived)).toBe("–");
  });

  it("has no number of messages and no last sync in the accounts lists", () => {
    accountsPage("/?view=accounts", data([account()], [shared]));
    const own = screen.getByRole("link", { name: "work" }).closest("tr")!;
    const other = screen.getByRole("link", { name: "team" }).closest("tr")!;
    expect(within(own).getAllByRole("cell").filter((c) => c.textContent === "–")).toHaveLength(1);
    expect(own.querySelector(".accounts-table__more")!.textContent).toMatch(/^– · /);
    expect(other.querySelector(".accounts-table__more")!.textContent).toBe("–");
    // Messages, then the last sync.
    expect([...other.querySelectorAll("td")].slice(-2).map((c) => c.textContent)).toEqual(["–", "–"]);
  });

  it("offers a new rule all folders only", async () => {
    const group = { id: 1, name: "Default" };
    const one = { id: 1, name: "work", kind: "imap", removed: false, owner: "alex", group, folders: [], foldersOmitted: true };
    answer = () =>
      json({ rules: [], accounts: [one, { ...one, id: 2, name: "small", folders: ["INBOX"], foldersOmitted: undefined }], groups: [group], minYears: 6, defaultTimeZone: "Europe/Berlin" } satisfies RetentionRules);
    window.history.replaceState(null, "", "/?view=retention&add=rule");
    render(<RetentionPage />);
    const choice = await screen.findByLabelText(t.ruleAccount);
    fireEvent.change(choice, { target: { value: "2" } });
    expect(screen.queryByText(want.choose)).toBeNull();
    fireEvent.change(choice, { target: { value: "1" } });
    expect(screen.getByText(want.choose)).toBeTruthy();
    expect(within(screen.getByLabelText(t.ruleFolder)).getAllByRole("option").map((o) => o.textContent)).toEqual([t.ruleAllFolders]);
  });

  it("says that the numbers of a deletion run are per account", async () => {
    const run = { id: 3, state: "proposed", createdAt: "2026-10-20T00:00:00Z", createdBy: "alex", candidates: 2, bytes: 2048, confirmedAt: null, confirmedBy: "", finishedAt: null, deleted: 0, kept: 0 } as DeletionReview["run"];
    const review: DeletionReview = { run, groups: [{ owner: "alex", account: "work", folder: "", group: null, year: 2014, messages: 2 }], foldersOmitted: true, candidates: [], listed: 0 };
    answer = (url) => (url === "/api/retention/runs" ? json({ runs: [run] }) : url === "/api/retention/runs/3" ? json(review) : url === "/api/legal-holds" ? json({ holds: [] }) : json({ rules: [], accounts: [], groups: [], minYears: 6, defaultTimeZone: "" }));
    window.history.replaceState(null, "", "/?view=retention&tab=runs&id=3");
    render(<RetentionPage />);
    const hint = await screen.findByText(want.run);
    const table = screen.getByRole("table", { name: t.runGroupsHead });
    expect(hint.compareDocumentPosition(table) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(within(table).getAllByRole("cell")[0]!.textContent).toBe("alex / work");
  });

  it("names a grant's selected folders without listing them", () => {
    const g = { accounts: [{ name: "work", folders: [], foldersOmitted: true }, { name: "info", folders: ["INBOX"] }] } as unknown as Grant;
    expect(accountsText(g)).toBe(`${want.grant}; info: INBOX`);
  });

  it("offers a new grant all folders only", async () => {
    const a = auditorTextFor(lang);
    answer = () => json({ grants: [] });
    render(<AuditorAccess twoFactor={false} accounts={data([account()])} />);
    await waitFor(() => expect(screen.getByRole("button", { name: a.grant })).toBeTruthy());
    fireEvent.click(screen.getByRole("button", { name: a.grant }));
    const d = within(screen.getByRole("dialog"));
    expect(d.queryByText(want.choose)).toBeNull();
    fireEvent.click(d.getByLabelText("work"));
    expect(d.getByText(want.choose)).toBeTruthy();
    const all = d.getByLabelText<HTMLInputElement>(a.allFoldersLater);
    expect(all.checked).toBe(true);
    expect(all.disabled).toBe(true);
  });
});

it("keeps what is collapsed in an account whose folders are not in the answer", () => {
  const collapsed = { work: ["", "Archive"], old: [""] };
  expect(prune(collapsed, data([account()]))).toEqual({ work: ["", "Archive"] });
});
