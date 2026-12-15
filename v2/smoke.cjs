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
      await page.goto(process.env.SITE || "http://127.0.0.1:8511/v2/");
      await page.locator("article h3").first().waitFor();
      if (!process.env.SITE) {
        assert.equal(
          await page.locator("article small").first().innerText(),
          "Tender",
        );
        if (width < 941)
          await page.getByRole("button", { name: "Filters" }).click();
        await page.getByLabel("All sources").selectOption("Zero");
        await page.getByText(/No matches/).waitFor();
        await page.getByText("Reset").click();
      }
      for (const name of ["Find jobs", "Market insights", "Sources"]) {
        await page.getByRole("button", { name, exact: true }).click();
        await page
          .locator(name === "Market insights" ? ".charts svg" : "article h3")
          .first()
          .waitFor();
        assert.ok(
          await page.evaluate(() => document.body.scrollWidth <= innerWidth),
        );
        console.log(width, name, await page.locator("section").innerText());
      }
      await page.close();
    }
  } finally {
    await browser.close();
  }
})();
