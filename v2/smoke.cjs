const { chromium } = require("playwright"),
  assert = require("node:assert/strict");
(async () => {
  const browser = await chromium.launch({
    executablePath: process.env.CHROME || "/usr/bin/chromium",
    args: ["--no-sandbox"],
  });
  try {
    for (const width of [390, 1680]) {
      const page = await browser.newPage({
        ignoreHTTPSErrors: true,
        viewport: { width, height: 900 },
      });
      page.setDefaultTimeout(8000);
      page.on("pageerror", console.error);
      if (!process.env.SITE) {
        await page.clock.install({ time: new Date("2026-12-14T08:00:00Z") });
        await page.route("**/api/jobs", async (route) => {
          const response = await route.fetch();
          const json = await response.json();
          json.rows[1].deadline = "2026-12-14T23:07:59+02:00";
          await route.fulfill({ json });
        });
      }
      await page.goto(process.env.SITE || "http://127.0.0.1:8511/v2/");
      await page.locator("article h3").first().waitFor();
      if (!process.env.SITE) {
        const sort = page.getByLabel("Sort");
        assert.equal(await sort.inputValue(), "Closing soon");
        assert.equal(
          await page.locator(".job").first().locator("time").count(),
          1,
        );
        await sort.fill("new");
        await sort.press("Enter");
        assert.equal(
          await page.locator(".job").first().locator("time").count(),
          0,
        );
        await page.getByText("Closes in 13h 7m").waitFor();
        await page.clock.fastForward(60000);
        await page.getByText("Closes in 13h 6m").waitFor();
        await page.getByText("Deadline not listed").waitFor();
        assert.equal(
          await page.locator("article small").first().innerText(),
          "Tender",
        );
        if (width < 941)
          await page.getByRole("button", { name: "Filters" }).click();
        await page.getByLabel("All sources").fill("Zero");
        await page.getByLabel("All sources").press("Enter");
        await page.getByText(/No matches/).waitFor();
        await page.getByText("Reset").click();
        assert.equal(await sort.inputValue(), "Closing soon");
      }
      assert.doesNotMatch(
        await page.locator("header").innerText(),
        /Market insights|Archive|Sources/,
      );
      assert.ok(
        await page.evaluate(() => document.body.scrollWidth <= innerWidth),
      );
      const footer = page.getByRole("contentinfo");
      assert.match(await footer.innerText(), /© [0-9]{4} JobEntra/);
      if (process.env.SITE) {
        for (const kind of ["insights", "sources", "archive"]) {
          assert.equal(
            await page.evaluate(
              async (kind) => (await fetch("/api/" + kind)).status,
              kind,
            ),
            403,
          );
        }
        await page.route("**/api/planner", (r) =>
          r.fulfill({ json: { admin: true, verified: true, signedIn: true } }),
        );
        await page.route("**/api/insights", (r) =>
          r.fulfill({
            json: {
              updated: Date.now() / 1000,
              rows: [
                {
                  company: "Sample",
                  district: "Huye",
                  category: "Employment",
                  added: "2026-12-12",
                },
              ],
            },
          }),
        );
        await page.route("**/api/sources", (r) =>
          r.fulfill({ json: { updated: Date.now()/1000, rows: [
            {Source:"Example board",Channel:"Jobs",Visible:4,"Latest record":"Success","Run (Kigali)":"10:30"}
          ] } }),
        );
        await page.goto(new URL("/?report=sources",process.env.SITE).href);
        await page.locator(".board").getByText("Example board").waitFor();
        await page.goto(new URL("/?report=insights", process.env.SITE).href);
        await page.waitForSelector(".charts svg");
        assert.equal(
          await page
            .locator("svg[aria-label='Rwanda district counts'] path")
            .count(),
          30,
        );
        await page.getByRole("button", { name: "30 days" }).click();
        await page.waitForFunction(
          () =>
            document
              .querySelector(".trendPanel [role=img]")
              ?.getAttribute("aria-label")
              ?.split(", ").length === 30,
        );
      }
      await page.close();
    }
  } finally {
    await browser.close();
  }
})();
