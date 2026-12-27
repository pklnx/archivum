import type { Page } from "@playwright/test";
import { expect, test } from "./fixtures";
import { menusOutOfReach, sideScrolls, wordsIn } from "./layout";

// pklnx/archivum#292: on a phone the names in the API keys and the retention
// rules table broke inside words, and the label of the recovery codes dialog's
// button ran out of it. Every word here is narrower than its column at 320 px,
// except the ones named as too long.
// Counter-proofs. In layout.css: drop the rule of api-key-table: "API keys"
// fails (broken words); drop only its max-inline-size, or give it
// `overflow-wrap: normal`: it fails too (the long word no longer breaks); drop
// the narrow padding of retention-table's menu cell: "retention rules" fails at
// 320 px; drop the recovery-modal footer rule: "recovery codes" fails. In
// RetentionPage.tsx: take app-wide-only off the period's header and cell, or
// show the rule's name or its period on a phone without PathText: "retention
// rules" fails.
const widths = [320, 375, 390];
const created = "2025-11-28T12:00:00Z";
const expires = "2099-11-28T12:00:00Z";
/** A word wider than any column of a phone. */
const tooLong = "Buchhaltungsdatensicherungsschlüsselverwaltung";

test.use({ hasTouch: true });

/** Changes what the demo answers to a GET of the path. */
const change = (page: Page, path: RegExp, more: object) =>
  page.route(path, async (route) => {
    if (route.request().method() !== "GET") return route.fallback();
    const response = await route.fetch();
    return route.fulfill({ response, json: { ...((await response.json()) as object), ...more } });
  });

const fonts = (page: Page) => page.evaluate(() => document.fonts.ready.then(() => true));

for (const { locale, tab, keys, rules, security, setup, code, enable, saved } of [
  {
    ...{ locale: "en-US", tab: "API keys", keys: "API keys", rules: "Rules", security: "Sign-in & security" },
    ...{ setup: "Set up authenticator app", code: "Authentication code", enable: "Enable two-factor authentication", saved: "I have saved the codes" },
  },
  {
    ...{ locale: "de-DE", tab: "API-Schlüssel", keys: "API-Schlüssel", rules: "Regeln", security: "Anmeldung & Sicherheit" },
    ...{ setup: "Authenticator-App einrichten", code: "Bestätigungscode", enable: "Zwei-Faktor-Authentifizierung aktivieren", saved: "Ich habe die Codes gespeichert" },
  },
]) {
  test.describe(`narrow screens in ${locale}`, () => {
    test.use({ locale });

    test("API keys: only a word wider than the column breaks", async ({ page }) => {
      const key = { hint: "WxYz", scopes: ["search", "read"], createdAt: created, expiresAt: expires, lastUsedAt: created, revokedAt: null, state: "active" };
      const names = ["Datensicherung Steuerberatung Hoffmann", "Backup", `Export ${tooLong}`];
      await change(page, /\/api\/profile\/api-keys$/, { keys: names.map((name, i) => ({ ...key, id: i + 1, name })) });
      for (const width of widths) {
        await page.setViewportSize({ width, height: 800 });
        await page.goto("/?view=profile");
        await page.getByRole("main").getByRole("tab", { name: tab, exact: true }).click();
        const table = page.getByRole("main").getByRole("table", { name: keys, exact: true });
        await expect(table.getByRole("button")).toHaveCount(names.length);
        await fonts(page);
        for (const name of names) {
          const { words, broken, outside } = await wordsIn(table.getByText(name, { exact: true }));
          expect(words.join(" "), `${width} px`).toBe(name);
          expect(broken, `${width} px: broken words in ${name}`).toEqual(name.includes(tooLong) ? [tooLong] : []);
          expect(outside, `${width} px: ${name} leaves its cell`).toBeLessThanOrEqual(0.5);
        }
        const covered = await table.locator("tbody tr").first().evaluate((tr) => tr.firstElementChild!.getBoundingClientRect().right - tr.lastElementChild!.getBoundingClientRect().left);
        expect(covered, `${width} px: the actions column covers the names`).toBeLessThanOrEqual(0.5);
        expect(await menusOutOfReach(table), `${width} px`).toEqual([]);
        expect(await sideScrolls(page), `${width} px: the page scrolls sideways`).toBe(false);
      }
    });

    test("retention rules: only a word wider than the column breaks", async ({ page }) => {
      const rule = { accountId: 1, accountKind: "imap", accountRemoved: false, owner: "demo", group: { id: 1, name: "Default" }, years: 10, timeZone: "Europe/Berlin", createdAt: created, createdBy: "demo" };
      await change(page, /\/api\/retention\/rules$/, {
        rules: [
          { ...rule, id: 901, account: "steuerberatung-hoffmann-lindqvist-journal", folder: "INBOX/Steuerberatung/Jahresabschluss 2025", note: "§147 AO: Buchungsbelege und Jahresabschlussunterlagen" },
          { ...rule, id: 902, account: tooLong, folder: "", note: "", timeZone: "America/Argentina/Buenos_Aires" },
        ],
      });
      for (const width of widths) {
        await page.setViewportSize({ width, height: 800 });
        await page.goto("/?view=retention");
        const table = page.getByRole("main").getByRole("table", { name: rules, exact: true });
        await expect(table.locator("tbody tr")).toHaveCount(2);
        await fonts(page);
        for (const [i, expected] of [[], [tooLong]].entries()) {
          const { words, broken, outside } = await wordsIn(table.getByRole("rowheader").nth(i));
          // The second line under the name: the period, the note and who made it.
          expect(words).toEqual(expect.arrayContaining(i === 0 ? ["steuerberatung", "10", "Berlin", "Jahresabschlussunterlagen", "demo"] : [tooLong, "10", "Buenos_Aires"]));
          expect(broken, `${width} px: broken words in rule ${i + 1}`).toEqual(expected);
          expect(outside, `${width} px: rule ${i + 1} leaves its cell`).toBeLessThanOrEqual(0.5);
        }
        expect(await menusOutOfReach(table), `${width} px`).toEqual([]);
        expect(await sideScrolls(page), `${width} px: the page scrolls sideways`).toBe(false);
      }
    });

    test("recovery codes: the label stays inside its button", async ({ page }) => {
      const off = { enabled: false, setupPending: false, admin: false };
      await page.route(/\/api\/profile\/2fa$/, (route) => route.fulfill({ json: off }));
      await page.route(/\/api\/profile\/2fa\/setup$/, (route) => route.fulfill({ json: { ...off, setupPending: true, secret: "MADE UP" } }));
      await page.route(/\/api\/profile\/2fa\/confirm$/, (route) =>
        route.fulfill({ json: { enabled: true, recoveryCodes: Array.from({ length: 10 }, (_, i) => `made-up-${i}`) } }),
      );
      for (const width of widths) {
        await page.setViewportSize({ width, height: 800 });
        await page.goto("/?view=profile");
        const main = page.getByRole("main");
        await main.getByRole("tab", { name: security, exact: true }).click();
        await main.getByRole("button", { name: setup, exact: true }).click();
        await main.getByLabel(code, { exact: true }).fill("123456");
        await main.getByRole("button", { name: enable, exact: true }).click();
        const button = page.getByRole("dialog").getByRole("button", { name: saved, exact: true });
        await expect(button).toBeVisible();
        await fonts(page);
        // By how many px the label leaves the button, on the worst side.
        const outside = await button.evaluate((b) => {
          const range = document.createRange();
          range.selectNodeContents(b);
          const label = range.getBoundingClientRect();
          const box = b.getBoundingClientRect();
          return Math.max(box.left - label.left, label.right - box.right, box.top - label.top, label.bottom - box.bottom);
        });
        expect(outside, `${width} px: the label leaves its button`).toBeLessThanOrEqual(0);
        await expect(button).toBeInViewport({ ratio: 1 });
        await button.click();
        await expect(page.getByRole("dialog")).toHaveCount(0);
      }
    });
  });
}
