import { useEffect, useRef } from "react";
import { init, use } from "echarts/core";
import { BarChart } from "echarts/charts";
import { GridComponent, TooltipComponent } from "echarts/components";
import { SVGRenderer } from "echarts/renderers";
use([BarChart, GridComponent, TooltipComponent, SVGRenderer]);
export default function Chart({
  title,
  data,
}: {
  title: string;
  data: [string, number][];
}) {
  const el = useRef<HTMLDivElement>(null);
  useEffect(() => {
    const plot = init(el.current!, undefined, { renderer: "svg" });
    plot.setOption({
      tooltip: { trigger: "axis", renderMode: "richText" },
      grid: { left: "44%", right: 44, top: 8, bottom: 8 },
      xAxis: { type: "value", show: false },
      yAxis: {
        type: "category",
        inverse: true,
        axisLine: { show: false },
        axisTick: { show: false },
        axisLabel: {
          interval: 0,
          width: el.current!.clientWidth * 0.39,
          overflow: "truncate",
        },
        data: data.map((x) => x[0]),
      },
      series: [
        {
          type: "bar",
          data: data.map((x) => x[1]),
          barMaxWidth: 16,
          itemStyle: {
            color:
              title.includes("locations") || title.includes("employers")
                ? "#5276ba"
                : "#008579",
            borderRadius: 4,
          },
          label: { show: true, position: "right" },
        },
      ],
    });
    const observer = new ResizeObserver(() => plot.resize());
    observer.observe(el.current!);
    return () => {
      observer.disconnect();
      plot.dispose();
    };
  }, [data]);
  return (
    <article>
      <h3>{title}</h3>
      <div
        ref={el}
        role="img"
        aria-label={data.map((x) => x.join(" ")).join(", ")}
        style={{ height: 240 }}
      />
    </article>
  );
}
