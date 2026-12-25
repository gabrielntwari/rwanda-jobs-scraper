const { chromium } = require("playwright");
const assert = require("node:assert/strict");
const base = process.env.SITE || "http://localhost:8341/";
const profile = {
  overview: [
    {
      name: "Example Candidate",
      headline: "Research Analyst",
      email: "candidate@example.org",
      phone: "+250 000 000 000",
      address: "Kigali, Rwanda",
      summary:
        "Research analyst working with public service teams to improve survey quality and make findings easier to use.",
    },
  ],
  education: [
    {
      level: "Diploma",
      field: "Applied Statistics",
      institution: "Example College",
      country: "Kenya",
      end: "2020",
    },
  ],
  experience: [
    {
      title: "Research Analyst",
      company: "Example Research Centre",
      start: "2023",
      status: "Current",
      description:
        "Designed survey checks that reduced missing responses by 18%.\nTrained 12 field officers to validate submissions before upload.",
    },
    {
      title: "Research Assistant",
      company: "Example Research Centre",
      start: "2020",
      end: "2023",
      description:
        "Prepared quarterly reports on service delivery across five districts.",
    },
  ],
  skills: [
    { skill: "SQL", proficiency: "Advanced" },
    { skill: "Data analysis" },
    { skill: "Excel" },
  ],
  languages: [
    { language: "English", fluency: "Fluent" },
    { language: "Kinyarwanda", fluency: "Native" },
  ],
  awards: [
    {
      award: "Research Excellence Award",
      issuer: "Example Research Centre",
      year: "2025",
    },
  ],
  publications: [
    {
      publication: "Measuring survey completeness",
      publisher: "Example Methods Review",
      published: "2024",
    },
  ],
  projects: [],
  certificates: [],
  memberships: [],
  volunteering: [],
  references: [{ referee: "Example Referee" }],
};
(async () => {
  const browser = await chromium.launch({
    executablePath: process.env.CHROME || "/usr/bin/chromium",
    args: ["--no-sandbox"],
  });
  try {
    const p = await browser.newPage({
      serviceWorkers: "block",
      ignoreHTTPSErrors: true,
    });
    p.setDefaultTimeout(9000);
    let params;
    await p.route("**/api/talent", (r) => {
      const a = r.request().postDataJSON();
      if (a?.action === "browse" || a?.action === "compare") {
        params = a;
        return r.fulfill({
          json: {
            list: [
              {
                key: "demo-1",
                cv: {
                  ...profile,
                  references: [],
                  overview: [
                    { name: "Example Candidate", headline: "Research Analyst" },
                  ],
                },
              },
            ],
            total: 1,
            more: false,
          },
        });
      }
      return r.fulfill({
        json:
          a?.action === "employerStatus"
            ? { signedIn: true, verified: true, recruiter: true, jobs: [] }
            : { signedIn: false },
      });
    });
    await p.goto(base + "talent/");
    await p.locator("#overview0name").waitFor();
    await p.locator("input[type=file]").setInputFiles({
      name: "sample.json",
      mimeType: "application/json",
      buffer: Buffer.from(JSON.stringify(profile)),
    });
    await p.getByText("File opened.", { exact: false }).waitFor();
    await p.getByText("Live preview", { exact: true }).click();
    await p.locator(".live-paper").waitFor();
    await p.getByText("Full-screen CV").click();
    await p.getByText("Close preview").click();
    await p.locator(".preview").click();
    await p.getByLabel("Include references").uncheck();
    await p.getByLabel("Section order").selectOption("education");
    for (const theme of ["modern", "classic", "concise"]) {
      await p.locator(".cv-theme").selectOption(theme);
      const content = await p.locator(".resume").innerText();
      assert(
        content.includes("candidate@example.org") &&
          !content.includes("Example Referee"),
      );
      assert(
        content.indexOf("Example College") <
          content.indexOf("Research Assistant"),
      );
      if (process.env.SAMPLE_DIR)
        await p.pdf({
          path: process.env.SAMPLE_DIR + "/" + theme + ".pdf",
          preferCSSPageSize: true,
        });
    }
    await p.goto(base + "employers/");
    await p.getByLabel("Search talent").fill("analyst SQL");
    await p.getByPlaceholder("Any skill").fill("SQL");
    await p.getByPlaceholder("Any language").fill("English");
    await p.getByLabel("Qualification").selectOption("Diploma");
    await p.getByRole("button", { name: "Search talent" }).click();
    await p.locator(".candidate summary").click();
    assert.deepEqual(params, {
      action: "browse",
      query: "analyst SQL",
      skill: "SQL",
      language: "English",
      level: "Diploma",
      offset: 0,
    });
    assert(
      !(await p.locator(".candidate").innerText()).includes(
        "candidate@example.org",
      ),
    );
    for (const width of [320, 390, 768, 1440]) {
      await p.setViewportSize({ width, height: 900 });
      assert(
        await p.evaluate(
          () => document.documentElement.scrollWidth <= innerWidth,
        ),
        String(width),
      );
    }
    await p.locator(".pick-cv").click();
    await p.getByText("Review shortlist").click();
    await p.locator(".compare-grid strong").waitFor();
    await p.getByText("Clear shortlist").click();
    await p.getByText("Clear filters").click();
    assert.equal(await p.locator(".candidate").count(), 0);
    console.log("CV and recruiter search passed");
  } finally {
    await browser.close();
  }
})();
