import { chromium } from "playwright-core";
import { preview } from "vite";
import { AxeBuilder } from "@axe-core/playwright";
import assert from "node:assert/strict";

const server = await preview({
  preview: { port: 14982, strictPort: true, host: "127.0.0.1", proxy: {} },
});
const browser = await chromium.launch({ channel: "msedge" });
try {
  const ctx = await browser.newContext();
  const page = await ctx.newPage();
  page.setDefaultTimeout(20000);
  const messages = [
    [
      "Maya Chen",
      "Spring launch · Creative direction",
      "Hi Alex,\n\nWe’re ready to move into the next phase of the spring launch. I’ve attached the revised creative brief with the new photography direction and updated milestones.\n\nCould you review the final concepts and share feedback by Thursday? I’ll consolidate notes before our Friday kickoff.\n\nThanks,\nMaya",
    ],
    [
      "Daniel Park",
      "Weekly product roundup",
      "Here’s what shipped this week and what’s next.",
    ],
    [
      "Olivia Bennett",
      "Updated partnership proposal",
      "Thanks for the thoughtful feedback yesterday.",
    ],
    [
      "Jordan Lee",
      "Design system review",
      "The updated components are ready for review.",
    ],
    [
      "Theo Brooks",
      "Offsite planning · Lisbon",
      "I’ve narrowed down the venue options.",
    ],
    [
      "Leah Walker",
      "Q2 budget forecast",
      "Sharing the revised spreadsheet for planning.",
    ],
    [
      "Nora Patel",
      "Research interviews",
      "I have three new customer sessions booked.",
    ],
    [
      "Aaron Silva",
      "Brand workshop recap",
      "Here are the main themes from our workshop.",
    ],
    [
      "Rina Kapoor",
      "Notes from the team",
      "A quick update before the weekend.",
    ],
  ].map(([sender, subject, body_text], i) => ({
    sender,
    subject,
    body_text,
    email_id: "m" + i,
    thread_id: "t" + i,
    sent_at: new Date(2026, 3, 17 - i, 10, 42).toISOString(),
    recipients: ["alex@example.test"],
    snippet: body_text.replace("Hi Alex,\n\n", ""),
    attachments: i
      ? []
      : [
          {
            filename: "Creative brief.pdf",
            attachment_id: "one",
            size_bytes: 214700,
          },
        ],
    has_attachments: !i,
    is_unread: i === 0,
  }));
  messages[1].body_html =
    '<h1>Product news</h1><table><tr><td>Release</td></tr></table><img src="https://tracker.invalid/pixel"><form><input></form><script>parent.bad=true</script><a href="javascript:alert(1)">bad</a><img width="4000" src="data:image/gif;base64,R0lGODlhAQABAIAAAAAAAP///ywAAAAAAQABAAACAUwAOw==">';
  messages[2].body_text +=
    "\nhttps://example.test/" + "a".repeat(500) + "\n> Old message";
  let memories = [],
    empty = false,
    tracked = 0;
  const account = {
    user_id: "demo",
    account_id: "a",
    display_label: "Alex Morgan",
    provider: "mock_gmail",
    status: "active",
    active_memory_provider: "mock_cognee",
  };
  const routes = {
    users: { access_token: "synthetic", user_id: "demo" },
    accounts: [account],
    "accounts/snapshots": [],
    "accounts/workspace-status": { workspace_state: "active" },
    "providers/status": {
      agent: { mode: "mock" },
      memory: { mock_cognee: { mode: "mock", ready: true } },
    },
    "memory/providers": [{ provider_name: "mock_cognee", is_mock: true }],
    "email/connectors": {},
    "email/sync-status": {
      checkpoint: {
        stage: "completed",
        coverage_label: "Inbox synced",
        emails_synced: 10,
      },
    },
    sessions: [{ session_id: "s", title: "Demo" }],
    "email/attachments/one": { preview_text: "Synthetic preview" },
    "memory/coverage": [
      { provider_name: "mock_cognee", processed: 2, available: 10, pending: 8 },
    ],
  };
  const errors = [];
  page.on("pageerror", (e) => {
    console.log(e.message);
    errors.push(e.message);
  });
  await page.route("**/*", (route) => {
    const u = new URL(route.request().url());
    if (u.hostname !== "127.0.0.1") {
      tracked++;
      return route.abort();
    }
    if (!u.pathname.startsWith("/api/") && !u.pathname.startsWith("/health"))
      return route.continue();
    const path = u.pathname.slice(8);
    if (path === "memory/items") return route.fulfill({ json: memories });
    if (path === "email/sync" && empty)
      return route.fulfill({
        status: 503,
        json: { detail: "Sync interrupted" },
      });
    if (path === "email/threads")
      return route.fulfill({
        json: empty
          ? []
          : messages.map((m, i) => ({
              ...m,
              last_message_at: m.sent_at,
              message_count: i === 0 ? 2 : 1,
              participants: [m.sender],
            })),
      });
    if (path === "email/messages")
      return route.fulfill({
        json: messages.filter((m) =>
          m.subject.includes(u.searchParams.get("q")),
        ),
      });
    if (path.startsWith("email/threads/")) {
      const m = messages[Number(path.slice(15))];
      return route.fulfill({
        json: {
          messages:
            m === messages[0]
              ? [
                  m,
                  {
                    ...m,
                    email_id: "next",
                    sender: "Alex Morgan",
                    recipients: ["maya@example.test"],
                    body_text:
                      "Thanks, Maya. I’ll send my notes by Thursday morning.",
                    attachments: [],
                  },
                ]
              : [m],
        },
      });
    }
    if (path.endsWith("/stream"))
      return route.fulfill({
        contentType: "text/event-stream",
        body:
          'event: delta\ndata: {"text":"hello"}\n\nevent: done\ndata: ' +
          JSON.stringify({
            user_message: { message_id: "1", role: "user", content: "Hello" },
            assistant_message: {
              message_id: "2",
              role: "assistant",
              content: "**Ready**",
              metadata: { sources: [messages[0]] },
            },
          }) +
          "\n\n",
      });
    return route.fulfill({ json: routes[path] || [] });
  });
  await page.goto("http://127.0.0.1:14982");
  const click = (s) => page.getByText(s, { exact: true }).first().click();
  await click("Inbox");
  await page.locator("article").first().waitFor();
  await page.evaluate(() => document.fonts.ready);
  for (const [width, height] of [
    [1920, 1080],
    [1440, 900],
    [1280, 720],
    [390, 844],
  ]) {
    await page.setViewportSize({ width, height });
    assert(
      await page.evaluate(
        () =>
          document.documentElement.scrollWidth <= innerWidth &&
          [...document.querySelectorAll(".reader,.scroll,.list,.panes")].every(
            (el) => el.scrollWidth <= el.clientWidth + 1,
          ),
      ),
    );
    await page.waitForTimeout(150);
    await page.screenshot({ path: "review/" + width + ".png" });
  }
  await page.setViewportSize({ width: 1440, height: 900 });
  await click("Ask Strands");
  const axe = async () =>
    assert.deepEqual(
      (
        await new AxeBuilder({ page })
          .withTags(["wcag2a", "wcag2aa", "wcag21aa"])
          .analyze()
      ).violations.map((v) => [
        v.id,
        v.nodes[0].target,
        v.nodes[0].failureSummary,
      ]),
      [],
    );
  await axe();
  await page.locator(".file").click();
  await page.getByText("Synthetic preview").waitFor();
  await page.getByTitle("Change theme").click();
  await page.waitForTimeout(300);
  await page.screenshot({ path: "review/dark.png" });
  await axe();
  await click("Weekly product roundup");
  const frame = page.frameLocator("iframe");
  await frame.getByText("Product news").waitFor();
  assert.equal(
    await frame.locator("script,form,input,a[href],img[src^=http]").count(),
    0,
  );
  assert.equal(tracked, 0);
  const pixel = page.waitForRequest("https://tracker.invalid/pixel");
  await click("Load external images");
  await pixel;
  await page.waitForTimeout(150);
  assert.equal(tracked, 1);
  await click("Updated partnership proposal");
  await page.locator("article a").waitFor();
  assert(
    await page
      .locator(".reader .scroll")
      .evaluate((el) => el.scrollWidth <= el.clientWidth + 1),
  );
  assert.equal(await page.locator("article a").count(), 1);
  await click("Quoted message");
  await page.getByLabel("Search emails").fill("Spring");
  await page.waitForFunction(
    () => document.querySelectorAll(".thread").length === 1,
  );
  await page.getByLabel("Ask assistant").fill("Hello");
  await page.getByTitle("Send", { exact: true }).click();
  await page.locator(".bubble strong").waitFor();
  await page.locator(".source").click();
  await page.locator(".file").waitFor();
  await page.getByTitle("Toggle full screen").click();
  await page.getByTitle("Toggle full screen").click();
  await click("Memory Explorer");
  await page.getByText(/No memories/).waitFor();
  memories = messages.map((m, i) => ({
    user_id: "demo",
    account_id: "a",
    provider_name: "mock_cognee",
    memory_id: "r" + i,
    content: m.snippet,
    updated_at: m.sent_at,
    tags: [
      [
        "Creative direction",
        "Product",
        "Partnerships",
        "Design systems",
        "Team events",
        "Finance",
      ][i % 6],
    ],
    metadata: {
      thread_id: m.thread_id,
      email_id: m.email_id,
      subject: m.subject,
      sender: m.sender,
    },
  }));
  await click("Memory Visualizer");
  await page.locator(".node").first().waitFor();
  await page.getByTitle("Next nodes").click();
  assert.equal(await page.locator(".node").count(), 3);
  await page.getByLabel("Group by").selectOption("tag");
  const node = page.locator(".node").first();
  const initial = await node.boundingBox();
  await page.mouse.move(initial.x + 30, initial.y + 25);
  await page.mouse.down();
  await page.mouse.move(initial.x + 65, initial.y + 35, { steps: 5 });
  await page.mouse.up();
  assert((await node.boundingBox()).x > initial.x + 25);
  await page.getByTitle("Fit and reset layout").click();
  await page.waitForTimeout(450);
  await page.screenshot({
    animations: "disabled",
    path: "review/map-dark.png",
  });
  await page.getByTitle("Change theme").click();
  await page.waitForTimeout(300);
  await page.screenshot({ animations: "disabled", path: "review/map.png" });
  await axe();
  await click("Creative direction");
  await page.locator(".node").first().click();
  await click("Open source email & attachments");
  await page.locator(".file").waitFor();
  await click("Memory Visualizer");
  await click("Vector Space");
  await page.getByText("Vector Space is unavailable").waitFor();
  await click("Memory Map");
  await page.getByTitle("Collapse groups").click();
  assert.equal(await page.locator(".node").count(), 0);
  await page.getByTitle("Show groups").click();
  await page.getByTitle("Zoom in").click();
  await page.getByTitle("Fit and reset layout").click();
  await page.getByTitle("Explore full screen").click();
  await page.getByTitle("Exit full screen").click();
  await click("Synchronization");
  await click("Settings");
  await click("Remove");
  await click("Cancel");
  await click("Archived Workspaces");
  await click("Inbox");
  empty = true;
  await page.reload();
  await page.getByText(/No mail yet/).waitFor();
  await page.getByTitle("Sync next batch").click();
  await page
    .getByRole("alert")
    .getByText("Sync interrupted")
    .or(page.getByRole("alert").filter({ hasText: "Sync interrupted" }))
    .first()
    .waitFor();
  assert.deepEqual(errors, []);
  console.log("Synthetic review passed");
} finally {
  await browser.close();
  server.httpServer.close();
}
