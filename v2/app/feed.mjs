// Reports contain aggregates, never job identities or deadlines.
export function prepareRows(page, rows, now, group) {
  if (page !== "jobs") return { rows, alternatives: new Map() };
  const active = rows.filter(
    (r) => Date.parse(r.deadline || r.archive_at) > now,
  );
  const alternatives = new Map();
  if (!group) return { rows: active, alternatives };
  const groups = new Map();
  const normalize = (s) => s.trim().replace(/\s+/g, " ").toLowerCase();
  for (const r of active) {
    if (
      !r.title?.trim() ||
      !r.company?.trim() ||
      !r.source ||
      !/^https?:\/\//i.test(r.source_url) ||
      !r.deadline ||
      r.deadline_conflict
    )
      continue;
    const key = JSON.stringify(
      [r.title, r.company, r.district || "", r.deadline].map(normalize),
    );
    if (!groups.has(key)) groups.set(key, []);
    groups.get(key).push(r);
  }
  const hidden = new Set();
  for (const group of groups.values()) {
    if (
      group.length < 2 ||
      new Set(group.map((r) => normalize(r.source))).size !== group.length
    )
      continue;
    // Keep the most complete listing and retain links to every matching source.
    const rank = (r) =>
      (r.category === "Other / review" ? 0 : 5) +
      [r.industry, r.experience, r.job_function, r.skills_text].filter(Boolean)
        .length;
    group.sort((a, b) => rank(b) - rank(a));
    alternatives.set(group[0], group.slice(1));
    for (const duplicate of group.slice(1)) hidden.add(duplicate);
  }
  return { rows: active.filter((r) => !hidden.has(r)), alternatives };
}
export function dueSoon(page, rows, now, isSaved) {
  return page === "jobs"
    ? rows.filter(
        (r) =>
          Date.parse(r.deadline) > now &&
          Date.parse(r.deadline) - now <= 172800000 &&
          isSaved(r),
      )
    : [];
}
