import districts from "./districts.json";
import { useEffect, useRef, useState } from "react";
import { init, use } from "echarts/core";
import { BarChart, LineChart, PieChart } from "echarts/charts";
import { GridComponent, TooltipComponent } from "echarts/components";
import { SVGRenderer } from "echarts/renderers";
use([
  BarChart,
  LineChart,
  PieChart,
  GridComponent,
  TooltipComponent,
  SVGRenderer,
]);
type Row = Record<string, string>;
type Series = [string, number][];
const palette = [
  "#007d73",
  "#496ec2",
  "#e49b36",
  "#925db2",
  "#d36559",
  "#4c9ca9",
  "#617080",
  "#9db2c5",
];
const num = (n: number) => n.toLocaleString("en-US");
const pct = (n: number, total: number) => ((100 * n) / total).toFixed(1) + "%";
function Plot({
  data,
  kind,
  label,
}: {
  data: Series;
  kind: string;
  label: string;
}) {
  const el = useRef<HTMLDivElement>(null);
  useEffect(() => {
    if (!el.current) return;
    const plot = init(el.current, undefined, { renderer: "svg" });
    const names = data.map((d) => d[0]),
      values = data.map((d) => d[1]);
    const category = {
      type: "category",
      data: names,
      axisLine: { show: false },
      axisTick: { show: false },
    };
    const line = kind === "trend",
      pie = kind === "mix";
    function draw() {
      const width = plot.getWidth();
      plot.setOption({
        animation: false,
        color: palette,
        tooltip: {
          trigger: pie ? "item" : "axis",
          renderMode: "richText",
          confine: true,
        },
        ...(pie
          ? {
              series: [
                {
                  type: "pie",
                  radius: ["53%", "84%"],
                  label: { show: false },
                  data: data.map(([name, value]) => ({ name, value })),
                },
              ],
            }
          : line
            ? {
                grid: { top: 20, left: 46, right: 24, bottom: 32 },
                xAxis: {
                  ...category,
                  boundaryGap: false,
                  axisLabel: {
                    hideOverlap: true,
                    formatter: (s: string) => (s.length === 7 ? s : s.slice(5)),
                  },
                },
                yAxis: {
                  type: "value",
                  minInterval: 1,
                  splitLine: { lineStyle: { color: "#e5edf4" } },
                },
                series: [
                  {
                    type: "line",
                    name: "Collected",
                    data: values,
                    symbolSize: 7,
                    showSymbol: true,
                    lineStyle: { width: 3 },
                    areaStyle: { opacity: 0.09 },
                  },
                ],
              }
            : {
                grid: { left: "43%", right: 48, top: 3, bottom: 3 },
                xAxis: { type: "value", show: false, max: "dataMax" },
                yAxis: {
                  ...category,
                  inverse: true,
                  axisLabel: {
                    interval: 0,
                    width: width * 0.38,
                    overflow: "truncate",
                  },
                },
                series: [
                  {
                    type: "bar",
                    data: values,
                    barMaxWidth: 15,
                    itemStyle: {
                      color:
                        kind === "district" || kind === "company"
                          ? palette[1]
                          : palette[0],
                      borderRadius: 4,
                    },
                    label: { show: true, position: "right" },
                  },
                ],
              }),
      });
    }
    draw();
    const observer = new ResizeObserver(() => {
      plot.resize();
      draw();
    });
    observer.observe(el.current);
    return () => {
      observer.disconnect();
      plot.dispose();
    };
  }, [data, kind]);
  return data.length ? (
    <div
      ref={el}
      role="img"
      aria-label={label + " — " + data.map((d) => d.join(" ")).join(", ")}
      style={{ height: 240, minWidth: 0 }}
    />
  ) : (
    <p>No recorded values for this selection.</p>
  );
}
const fields = [
  ["district", "Locations"],
  ["industry", "Industries"],
  ["job_function", "Job functions"],
  ["source", "Sources"],
  ["company", "Employers"],
];
export default function Insights({
  rows,
  updated,
  tally,
}: {
  rows: Row[];
  updated: number;
  tally: (r: Row[], k: string) => Series;
}) {
  const [period, setPeriod] = useState("Month");
  const total = rows.length;
  const grouped = fields.map(([key, title]) => ({
    key,
    title,
    counts: tally(rows, key),
    known: rows.filter((r) => r[key]).length,
  }));
  const mix = tally(rows, "category");
  const missing = total - mix.reduce((s, d) => s + d[1], 0);
  if (missing) mix.push(["Unclassified", missing]);
  const days = tally(rows, "added").filter(([date]) => Number.isFinite(Date.parse(date))).sort(([a], [b]) => a.localeCompare(b));
  const day = 86400000;
  const iso = (ms: number) => new Date(ms).toISOString().slice(0, 10);
  const today = Date.parse(iso(updated * 1000 + 7200000));
  const week = (ms: number) => ms - ((new Date(ms).getUTCDay() + 6) % 7) * day;
  const districtCounts = new Map(tally(rows, "district"));
  const peak = Math.max(
    1,
    ...Object.keys(districts).map((k) => districtCounts.get(k) || 0),
  );
  const daily = new Map(days);
  const calendar: Series = Array.from({ length: 56 }, (_, i) => {
    const date = iso(week(today) - (56 - i) * day);
    return [date, daily.get(date) || 0];
  });
  const high = Math.max(1, ...calendar.map((d) => d[1]));
  const bucket = (ms: number) =>
    period === "Month"
      ? iso(ms).slice(0, 7)
      : iso(period === "Week" ? week(ms) : ms);
  const buckets = new Map<string, number>();
  const start =
    period === "Month"
      ? Date.parse(days[0]?.[0] || iso(today))
      : period === "Week"
        ? week(today) - 11 * 7 * day
        : today - 29 * day;
  for (let ms = start; ms <= today; ms += day) buckets.set(bucket(ms), 0);
  for (const [date, n] of days) {
    const key = bucket(Date.parse(date));
    if (buckets.has(key)) buckets.set(key, buckets.get(key)! + n);
  }
  const count = (offset: number) =>
    days.reduce((sum, [date, n]) => {
      const age = (today - Date.parse(date)) / day;
      return sum + (age > offset && age <= offset + 7 ? n : 0);
    }, 0);
  const recent = count(0),
    prior = count(7);
  const shifts = grouped[2].counts
    .map(([name]) => {
      const counts = [0, 0];
      for (const row of rows) {
        const age = (today - Date.parse(row.added)) / day;
        if (row.job_function === name && age >= 1 && age <= 14)
          counts[age <= 7 ? 0 : 1]++;
      }
      return {
        name,
        current: counts[0],
        previous: counts[1],
        change: counts[0] - counts[1],
      };
    })
    .filter((d) => d.current + d.previous)
    .sort((a, b) => Math.abs(b.change) - Math.abs(a.change))
    .slice(0, 7);
  const lead = grouped[3].counts[0];
  const kigali = grouped[0].counts.find((d) => d[0] === "Kigali")?.[1] || 0;
  return (
    <div className="charts">
      <article className="trendPanel">
        <div className="trendTitle">
          <h3>Listings collected over time</h3>
          <div>
            {["Month", "Week", "Day"].map((p, i) => (
              <button
                key={p}
                aria-pressed={period === p}
                onClick={() => setPeriod(p)}
              >
                {["All months", "12 weeks", "30 days"][i]}
              </button>
            ))}
          </div>
        </div>
        <p>
          Collection dates in Kigali through {iso(today)}. The latest period is
          incomplete. Gaps can reflect missed collections or no matches.
        </p>
        <Plot data={Array.from(buckets)} kind="trend" label="Collections" />
        <div className="signals">
          <div>
            <b>{num(recent)}</b>Last 7 complete days · {num(prior)} in the
            previous 7
            {prior > 0
              ? " (" + (((recent - prior) * 100) / prior).toFixed(1) + "%)"
              : ""}
          </div>
          <div>
            <b>{pct(kigali, total)}</b>Listed in Kigali · {num(kigali)} of{" "}
            {num(total)}
          </div>
          {lead && (
            <div>
              <b>{pct(lead[1], total)}</b>From {lead[0]} · largest source
            </div>
          )}
        </div>
      </article>
      <article>
        <h3>Listing types</h3>
        <p>Share of all {num(total)} matching listings</p>
        <div className="mixGrid">
          <Plot data={mix} kind="mix" label="Listing types" />
          <div>
            {mix.map(([name, n], i) => (
              <div className="mixItem" key={name}>
                <span style={{ background: palette[i % palette.length] }} />
                {name}
                <strong>{num(n)}</strong>
                {pct(n, total)}
              </div>
            ))}
          </div>
        </div>
      </article>
      <article>
        <h3>Data completeness</h3>
        <p>How often each field is recorded across matching listings</p>
        {grouped.map(({ key, title, known }) => (
          <div key={key} className="coverage">
            <div>
              {title}
              <span>
                {num(total - known)} missing ·{" "}
                <strong>{pct(known, total)}</strong> recorded
              </span>
            </div>
            <progress value={known} max={total} />
          </div>
        ))}
      </article>
      <article>
        <h3>Weekly change by job function</h3>
        <p>
          Largest changes in collection volume across two complete seven-day
          periods
        </p>
        {shifts.length ? (
          <table>
            <thead>
              <tr>
                <th>Function</th>
                <th>Previous</th>
                <th>Latest</th>
                <th>Change</th>
              </tr>
            </thead>
            <tbody>
              {shifts.map((d) => (
                <tr key={d.name}>
                  <td>{d.name}</td>
                  <td>{d.previous}</td>
                  <td>{d.current}</td>
                  <td>
                    <strong>
                      {d.change > 0 ? "+" : ""}
                      {d.change}
                    </strong>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        ) : (
          <p>No classified functions recorded in the last 14 complete days.</p>
        )}
      </article>
      {["experience", "skills_text"].map((field) => {
        const present = rows.filter((r) => r[field]);
        const counts = tally(
          present.flatMap((r) =>
            r[field].split(", ").map((term) => ({ term })),
          ),
          "term",
        ).slice(0, 10);
        return (
          <article key={field}>
            <h3>
              {field === "experience"
                ? "Experience requirements"
                : "Skills mentioned"}
            </h3>
            <p>
              {present.length} of {rows.length} listings have data.{" "}
              {field === "skills_text" ? "Mentions can overlap." : ""}
            </p>
            {counts.map(([label, n]) => (
              <a
                key={label}
                href={
                  "/?" +
                  new URLSearchParams({
                    [field === "experience" ? field : "q"]: label,
                  })
                }
              >
                {label} · {n} ↗
              </a>
            ))}
          </article>
        );
      })}
      <article>
        <h3>Listings by district</h3>
        <p>
          Darker districts have more listings. Select a district to see open
          listings. Kigali citywide entries are counted separately (
          {districtCounts.get("Kigali") || 0}).
        </p>
        <svg
          viewBox="0 0 435 375"
          style={{ maxHeight: 310 }}
          aria-label="Rwanda district counts"
        >
          {Object.entries(districts).map(([name, d]) => {
            const n = districtCounts.get(name) || 0;
            return (
              <a
                key={name}
                href={"/?district=" + name}
                aria-label={name + " · " + n}
              >
                <path
                  d={d}
                  stroke="white"
                  strokeWidth={1}
                  fill={n ? "#1c518c" : "#e0e7f0"}
                  fillOpacity={n ? 0.22 + 0.78 * Math.sqrt(n / peak) : 1}
                >
                  <title>
                    {name} · {n}
                  </title>
                </path>
              </a>
            );
          })}
        </svg>
        <small>
          Adapted from Open Data Rwanda (2012) via{" "}
          <a href="https://www.geoboundaries.org/api/current/gbOpen/RWA/ADM2/">
            geoBoundaries
          </a>{" "}
          · <a href="https://creativecommons.org/licenses/by/4.0/">CC BY 4.0</a>
        </small>
      </article>
      <article>
        <h3>Collection calendar</h3>
        <p>
          Eight complete weeks, Monday to Sunday. Darker cells indicate more
          listings first collected. Zero can also indicate a missed collection.
        </p>
        <div
          style={{
            display: "grid",
            gridTemplateColumns: "repeat(7,1fr)",
            gap: 4,
          }}
        >
          {["Mo", "Tu", "We", "Th", "Fr", "Sa", "Su"].map((d) => (
            <b key={d}>{d}</b>
          ))}
          {calendar.map(([date, n]) => (
            <span
              key={date}
              title={date + " · " + n}
              aria-label={date + " · " + n}
              style={{
                background:
                  "rgba(29,83,145," +
                  (n ? 0.16 + (0.84 * n) / high : 0.04) +
                  ")",
                color: n / high > 0.59 ? "white" : "#102342",
                borderRadius: 5,
                padding: "6px 0",
                textAlign: "center",
                fontSize: 13,
              }}
            >
              {n}
            </span>
          ))}
        </div>
        <p>
          {calendar[0][0]} – {calendar[55][0]}
        </p>
      </article>
      <article>
        <h3>Pay disclosure</h3>
        <p>
          {rows.filter((r) => r.pay).length} of {total} listings include a
          reported salary range and currency. Pay periods vary, so amounts are
          not averaged.
        </p>
        {tally(
          rows.filter((r) => r.pay),
          "industry",
        )
          .slice(0, 8)
          .map(([label, n]) => (
            <a key={label} href={"/?industry=" + encodeURIComponent(label)}>
              {label} · {n} with pay data ↗
            </a>
          ))}
      </article>
      {grouped.map(({ key, title, known, counts }) => (
        <article key={key}>
          <h3>Top {title.toLowerCase()}</h3>
          <p>
            {counts.length
              ? counts[0][0] +
                " accounts for " +
                pct(counts[0][1], known) +
                " of " +
                num(known) +
                " listings with this field."
              : ""}
          </p>
          <Plot data={counts.slice(0, 7)} kind={key} label={title} />
          <small>
            {total - known} missing of {total}
          </small>
          <details>
            <summary>Explore open listings</summary>
            {counts.slice(0, 7).map(([name]) => (
              <a key={name} href={"/?" + new URLSearchParams({ [key]: name })}>
                {name} ↗
              </a>
            ))}
          </details>
        </article>
      ))}
    </div>
  );
}
