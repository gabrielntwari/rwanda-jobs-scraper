export function cvChecks(p, headline) {
  const info = p.overview[0],
    hints = [];
  const contact = info.email?.trim() || info.phone?.trim();
  const basics = [
    [info.name?.trim(), 0, "Enter your name"],
    [headline, 0, "Add a headline or current position"],
    [contact, 0, "Add an email or phone number"],
    [info.summary?.trim(), 0, "Write a short professional summary"],
    [
      p.education.some((r) => r.institution?.trim()) ||
        p.experience.some((r) => r.title?.trim()) ||
        p.projects.some((r) => r.name?.trim()),
      1,
      "Add education, a position or a project",
    ],
    [p.skills.some((r) => r.skill?.trim()), 3, "Add relevant skills"],
  ];
  for (const [ok, step, label] of basics) if (!ok) hints.push({ step, label });
  const count = basics.length - hints.length;
  if (
    info.email?.trim() &&
    !/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(info.email.trim())
  )
    hints.push({ step: 0, label: "Check your CV email format" });
  const seen = new Set();
  for (const row of p.skills) {
    const key = row.skill?.trim().toLowerCase().replace(/\s+/g, " ");
    if (!key) continue;
    if (seen.has(key)) {
      hints.push({ step: 3, label: "Review repeated skill · " + row.skill });
      break;
    }
    seen.add(key);
  }
  for (const [step, rows] of [
    [1, p.education],
    [2, p.experience],
    [9, p.memberships],
    [10, p.volunteering],
  ]) {
    if (rows.some((r) => r.start && r.end && Number(r.end) < Number(r.start)))
      hints.push({
        step,
        label:
          "Check dates in " +
          ["education", "experience", "memberships", "volunteering"][
            [1, 2, 9, 10].indexOf(step)
          ],
      });
  }
  return { count, total: basics.length, hints };
}
