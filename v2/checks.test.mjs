import test from "node:test";
import assert from "node:assert/strict";
import { prepareRows, dueSoon } from "./app/feed.mjs";
import { cvChecks } from "./app/talent/checks.mjs";
const now = Date.parse("2026-05-01T12:00:00Z");
const job = {
  title: "Officer (A)",
  company: "Example",
  district: "Huye",
  deadline: "2026-05-02T23:59:59+02:00",
  source: "Board",
  source_url: "https://example.org/1",
};
const other = {
  ...job,
  source: "Employer",
  source_url: "https://example.org/2",
  experience: "3+",
};
for (const report of ["insights", "sources", "archive"])
  test(report + " bypasses job-specific processing", () => {
    const rows = [{ Source: "Board", deadline: job.deadline }];
    assert.equal(prepareRows(report, rows, now, true).rows, rows);
    assert.deepEqual(
      dueSoon(report, rows, now, () => assert.fail()),
      [],
    );
  });
test("hide expired jobs and enforce the 48 hour boundary", () => {
  const rows = [
    job,
    { ...job, deadline: null, archive_at: new Date(now + 1).toISOString() },
    ...[-1, 0, 172800000, 172800001].map((t) => ({
      ...job,
      deadline: new Date(now + t).toISOString(),
    })),
  ];
  assert.equal(prepareRows("jobs", rows, now, false).rows.length, 4);
  assert.equal(dueSoon("jobs", rows, now, () => true).length, 2);
});
test("retain all sources, favor complete listings and keep tracked copies separate", () => {
  const data = prepareRows("jobs", [job, other], now, true);
  assert.deepEqual(data.rows, [other]);
  assert.deepEqual(data.alternatives.get(other), [job]);
  assert.equal(prepareRows("jobs", [job, other], now, false).rows.length, 2);
});
test("distinguish institutions, districts, deadlines, unknown companies and conflicting dates", () => {
  for (const change of [
    { title: "Officer (B)" },
    { district: "Kigali" },
    { deadline_conflict: true },
    { company: "" },
    { deadline: "2026-06-05" },
    { source: "Board" },
    { source_url: "javascript:void(0)" },
  ]) {
    assert.equal(
      prepareRows("jobs", [job, { ...other, ...change }], now, true).rows
        .length,
      2,
    );
  }
});
test("CV hints flag duplicates and date problems without requiring optional sections", () => {
  const r = cvChecks(
    {
      overview: [{ name: "Candidate", email: "bad", summary: "Example" }],
      skills: [{ skill: "SQL" }, { skill: " sql " }],
      education: [],
      experience: [{ title: "Developer", start: "2024", end: "2022" }],
      projects: [],
      memberships: [],
      volunteering: [],
    },
    "Developer",
  );
  assert.deepEqual(
    r.hints.map((h) => h.step),
    [0, 3, 2],
  );
});
