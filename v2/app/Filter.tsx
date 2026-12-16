import { useState, useId, useRef, useEffect } from "react";

type Props = {
  label: string;
  value: string;
  choices: string[];
  counts?: Map<string, number>;
  choose: (value: string) => void;
};
export default function Filter({
  label,
  value,
  choices,
  counts,
  choose,
}: Props) {
  const id = useId(),
    input = useRef<HTMLInputElement>(null);
  const [query, type] = useState(""),
    [open, expand] = useState(false),
    [active, highlight] = useState(0);
  const options = (counts ? ["", ...choices] : choices).filter((v) =>
    (v || label).toLowerCase().includes(query.trim().toLowerCase()),
  );
  function start() {
    type("");
    highlight(0);
    expand(true);
  }
  function select(v: string) {
    choose(v);
    expand(false);
    type("");
    input.current?.blur();
  }
  useEffect(() => {
    if (open)
      document
        .getElementById(id + "-" + active)
        ?.scrollIntoView({ block: "nearest" });
  }, [open, active, id]);
  return (
    <>
      <input
        ref={input}
        className="picker"
        autoComplete="off"
        role="combobox"
        aria-label={label}
        aria-autocomplete="list"
        aria-expanded={open}
        aria-controls={id}
        aria-activedescendant={
          open && options.length ? id + "-" + active : undefined
        }
        placeholder={open ? "Type to search…" : label}
        value={open ? query : value}
        onFocus={start}
        onClick={() => {
          if (!open) start();
        }}
        onBlur={() => expand(false)}
        onChange={(e) => {
          type(e.target.value);
          expand(true);
          highlight(0);
        }}
        onKeyDown={(e) => {
          if (e.key === "Escape") {
            e.preventDefault();
            expand(false);
            input.current?.blur();
          }
          if (e.key === "Enter" && open) {
            e.preventDefault();
            if (options[active] !== undefined) select(options[active]);
          }
          if (e.key === "ArrowDown" || e.key === "ArrowUp") {
            e.preventDefault();
            if (!open) {
              start();
              return;
            }
            highlight((i) =>
              Math.max(
                0,
                Math.min(
                  options.length - 1,
                  i + (e.key === "ArrowDown" ? 1 : -1),
                ),
              ),
            );
          }
        }}
      />
      {open && (
        <span
          role="listbox"
          aria-label={label}
          id={id}
          className="picklist"
          onMouseDown={(e) => e.preventDefault()}
        >
          {options.length ? (
            options.map((v, i) => (
              <span
                role="option"
                key={v}
                id={id + "-" + i}
                aria-selected={v === value}
                data-active={i === active}
                onClick={(e) => {
                  e.preventDefault();
                  select(v);
                }}
              >
                {v || label}
                {counts && v && <b>{counts.get(v) ?? 0}</b>}
              </span>
            ))
          ) : (
            <span>No matches</span>
          )}
        </span>
      )}
    </>
  );
}
