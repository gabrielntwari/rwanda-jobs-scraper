const { chromium } = require("playwright"),
  assert = require("node:assert/strict");
(async () => {
  const browser = await chromium.launch({
    executablePath: process.env.CHROME || "/usr/bin/chromium",
    args: ["--no-sandbox"],
  });
  try {
    for (const width of [390, 1680]) {
      const page = await browser.newPage({ viewport: { width, height: 900 } });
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
      for (const name of [
        "Find jobs",
        "Market insights",
        "Sources",
        "Archive",
      ]) {
        await page.getByRole("button", { name, exact: true }).click();
        await page
          .locator(name === "Market insights" ? ".charts svg" : "article h3")
          .first()
          .waitFor();
        assert.ok(
          await page.evaluate(() => document.body.scrollWidth <= innerWidth),
        );
        if (name === "Market insights") {
          await page.waitForFunction(() => {
            const plots = document.querySelectorAll('.charts [role="img"]');
            return (
              plots.length === 7 &&
              [...plots].every((plot) => {
                const svg = plot.querySelector("svg");
                return (
                  svg &&
                  svg.clientWidth >= plot.clientWidth - 1 &&
                  svg.clientHeight >= 230 &&
                  svg.querySelector("path")
                );
              })
            );
          });
          for (const [name, points] of [
            ["30 days", 30],
            ["12 weeks", 12],
          ]) {
            await page.getByRole("button", { name, exact: true }).click();
            const label = await page
              .locator(".trendPanel [role=img]")
              .getAttribute("aria-label");
            assert.equal(label.split(", ").length, points);
          }
          assert.equal(await page.locator(".coverage progress").count(), 5);
        }
        const footer = page.getByRole("contentinfo");
        assert.match(await footer.innerText(), /© [0-9]{4} Rwanda Jobs Portal/);
        assert.equal(await footer.locator("a").count(), 8);
        await footer.getByRole("button", { name: "Back to top" }).click();
        await page.waitForFunction(() => window.scrollY === 0);
        console.log(width, name, await page.locator("section").innerText());
      }
      await page.close();
    }
  } finally {
    await browser.close();
  }
})();
