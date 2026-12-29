// An error answer to the mail frame's own request (/api/messages/<id>/html):
// the message view says what happened in place of the frame, and the answer
// itself never shows. The answers are the server's, given by the test.
import type { Page } from "@playwright/test";
import { expect, test, type Guards } from "./fixtures";
import { frameOf, mailReady } from "./mailFrame";

const htmlPath = /\/api\/messages\/[0-9a-f]{64}\/html$/;

/** The id of the one message a search finds; the list only, the message is not opened. */
async function idOf(page: Page, query: string): Promise<string> {
  const res = await page.request.get(`/api/messages?q=${query}`);
  const list = (await res.json()) as { messages: { id: string }[] };
  expect(list.messages).toHaveLength(1);
  return list.messages[0]!.id;
}

/** Answers the frame's request with an error. */
async function refuse(page: Page, guards: Guards, id: string, status: number, body: string, contentType = "application/json; charset=utf-8") {
  guards.allowHTTPError(`/api/messages/${id}/html`, status);
  await page.route(htmlPath, (route) => route.fulfill({ status, contentType, body }));
}

const cases = [
  { name: "429, the server is busy", status: 429, body: '{"error":"too many requests","code":"answers_busy","retryAfter":5}', text: "Could not load message: The server is busy. Try again in a moment." },
  { name: "500, too large", status: 500, body: '{"error":"the answer is too large","code":"answer_too_large"}', text: "Could not load message: This is too large to show." },
  { name: "404", status: 404, body: '{"error":"not found"}', text: "Could not load message: not found" },
  { name: "403 as plain text", status: 403, body: "host not allowed", type: "text/plain; charset=utf-8", text: "This page could not be loaded" },
  { name: "502 as JSON of another server", status: 502, body: '{"message":"bad gateway"}', text: "This page could not be loaded" },
];
for (const c of cases) {
  test(`an error answer in the mail frame shows as a text: ${c.name}`, async ({ page, guards }) => {
    const id = await idOf(page, "itinerary");
    await refuse(page, guards, id, c.status, c.body, c.type);
    await page.goto(`/?m=${id}`);
    const article = page.getByRole("article");
    await expect(article.getByRole("alert")).toHaveText(c.text);
    await expect(frameOf(page)).toHaveCount(0);
    await expect(page.locator("body")).not.toContainText(c.body);
    // The text view works, and back at the HTML the frame asks again.
    await page.unroute(htmlPath);
    await article.getByRole("button", { name: "Show text" }).click();
    await expect(article.getByRole("alert")).toHaveCount(0);
    await article.getByRole("button", { name: "Show HTML" }).click();
    await mailReady(page);
    await expect(frameOf(page)).toBeVisible();
  });
}

test("a 401 in the mail frame, the session ended: the login page", async ({ page, guards }) => {
  const id = await idOf(page, "itinerary");
  await refuse(page, guards, id, 401, '{"error":"login required"}');
  let ended = false;
  guards.allowHTTPError("/api/session", 401);
  await page.route("/api/session", (route) =>
    ended ? route.fulfill({ status: 401, contentType: "application/json", body: '{"error":"login required","setupRequired":false}' }) : route.fallback(),
  );
  page.on("request", (r) => {
    if (htmlPath.test(r.url())) ended = true;
  });
  await page.goto(`/?m=${id}`);
  await expect(page.getByLabel("Password", { exact: true })).toBeVisible();
  await expect(page.getByRole("article")).toHaveCount(0);
  await expect(page.locator("body")).not.toContainText("login required");
});

test("an error answer stays with its mail, also one that comes after another mail was opened", async ({ page, guards }) => {
  const id = await idOf(page, "itinerary");
  guards.allowHTTPError(`/api/messages/${id}/html`, 429);
  const busy = { status: 429, contentType: "application/json", body: '{"error":"busy","code":"answers_busy"}' };
  let release = () => {};
  const released = new Promise<void>((resolve) => (release = resolve));
  let asked = () => {};
  const waiting = new Promise<void>((resolve) => (asked = resolve));
  let answered: Promise<unknown> = Promise.resolve();
  let requests = 0;
  // The first answer comes at once, the second when the test says so.
  await page.route(new RegExp(`/api/messages/${id}/html$`), (route) => {
    if (++requests === 1) return route.fulfill(busy);
    // The browser may have dropped the request with its frame.
    answered = released.then(() => route.fulfill(busy)).catch(() => {});
    asked();
    return answered;
  });
  await page.goto(`/?m=${id}`);
  const article = page.getByRole("article");
  await expect(article.getByRole("alert")).toBeVisible();
  await article.getByRole("button", { name: "Show text" }).click();
  await article.getByRole("button", { name: "Show HTML" }).click();
  await waiting;
  await page.getByRole("list", { name: "Messages" }).getByRole("button", { name: /Photos from the weekend and the lease/ }).click();
  await mailReady(page, /Hi Alex,/);
  release();
  await answered;
  await expect(article.getByRole("heading", { level: 1 })).toHaveText("Photos from the weekend and the lease");
  await expect(frameOf(page)).toBeVisible();
  await expect(article.getByRole("alert")).toHaveCount(0);
});
