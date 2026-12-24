import view from "./view.ts";

const fields = {
  overview: [
    "name",
    "headline",
    "phone",
    "email",
    "address",
    "district",
    "summary",
    "availability",
    "work",
    "role",
    "portfolio",
  ],
  education: [
    "level",
    "country",
    "institution",
    "field",
    "start",
    "end",
    "status",
  ],
  experience: ["title", "company", "start", "end", "status", "description"],
  skills: ["skill", "proficiency"],
  languages: ["language", "fluency"],
  certificates: ["name", "issuer", "year"],
  projects: ["name", "url", "description"],
  awards: ["award", "issuer", "year", "description"],
  publications: ["publication", "authors", "publisher", "published", "link"],
  memberships: ["organization", "membership", "start", "status", "end"],
  volunteering: [
    "position",
    "organization",
    "start",
    "status",
    "end",
    "description",
  ],
  references: ["referee", "position", "organization", "email", "phone"],
};

export function validProfile(p: any) {
  if (
    !p ||
    typeof p !== "object" ||
    Object.keys(p).some((k) => !Object.hasOwn(fields, k))
  )
    return false;
  for (const [section, keys] of Object.entries(fields)) {
    if (
      !Object.hasOwn(p, section) &&
      [
        "awards",
        "publications",
        "memberships",
        "volunteering",
        "references",
      ].includes(section)
    )
      continue;
    const list = p[section];
    if (
      !Array.isArray(list) ||
      list.length > 40 ||
      (section === "overview" && list.length !== 1)
    )
      return false;
    for (const item of list) {
      if (!item || typeof item !== "object" || Array.isArray(item))
        return false;
      for (const [key, value] of Object.entries(item)) {
        if (
          !keys.includes(key) ||
          typeof value !== "string" ||
          value.length >
            (["summary", "description"].includes(key) ? 1500 : 200) ||
          value.includes("\0")
        )
          return false;
      }
      if (!item[keys[0]]?.trim()) return false;
      if (section === "education") {
        if (!item.country || !item.institution?.trim()) return false;
        if (
          item.country === "Rwanda" &&
          !["Primary", "Secondary", "TVET"].includes(item.level) &&
          !view.hli.includes(item.institution)
        )
          return false;
      }
      if (item.start && item.end && Number(item.end) < Number(item.start))
        return false;
    }
  }
  return true;
}

// Copy known fields only. Never inherit new profile fields by default.
export function sharedProfile(
  p: Record<string, Record<string, string>[]>,
  options: { includeEmail?: boolean; includePhone?: boolean } = {},
) {
  const visible = {
    ...fields,
    overview: [
      "name",
      "headline",
      "summary",
      ...(options.includeEmail === true ? ["email"] : []),
      ...(options.includePhone === true ? ["phone"] : []),
    ],
    references: [] as string[],
    projects: ["name", "description"],
    publications: ["publication", "authors", "publisher", "published"],
  };
  return Object.fromEntries(
    Object.entries(visible).map(([section, keys]) => [
      section,
      keys.length
        ? (p[section] || []).map((row) =>
            Object.fromEntries(
              keys.filter((k) => row[k]).map((k) => [k, row[k]]),
            ),
          )
        : [],
    ]),
  );
}
