import { useState, useEffect } from "react";
export function Reminders({
  due,
  visible,
}: {
  due: Record<string, string>[];
  visible: boolean;
}) {
  const [enabled, set] = useState(false);
  const [notice, note] = useState("");
  useEffect(() => {
    try {
      set(localStorage.getItem("rj:remind") === "1");
    } catch {}
  }, []);
  useEffect(() => {
    if (
      !enabled ||
      !due.length ||
      !("Notification" in window) ||
      Notification.permission !== "granted" ||
      !navigator.serviceWorker
    )
      return;
    const key =
      "rj:due:" + new Date(Date.now() + 7200000).toISOString().slice(0, 10);
    if (localStorage.getItem(key)) return;
    navigator.serviceWorker.ready
      .then(async (reg) => {
        if (localStorage.getItem(key)) return;
        await reg.showNotification("RwandaJobs · Closing soon", {
          body:
            due.length +
            " saved listing(s) close within 48 hours. Open My jobs to review them.",
          tag: "rj-deadline",
        });
        localStorage.setItem(key, "1");
      })
      .catch(() => note("Browser reminders unavailable."));
  }, [enabled, due.length]);
  if (!visible) return null;
  return (
    <div>
      <button
        onClick={async () => {
          if (
            !enabled &&
            (!("Notification" in window) ||
              !navigator.serviceWorker ||
              (await Notification.requestPermission()) !== "granted")
          ) {
            note("Allow notifications in your browser to use reminders.");
            return;
          }
          localStorage.setItem("rj:remind", enabled ? "0" : "1");
          set(!enabled);
          note("");
        }}
      >
        {enabled ? "Turn off deadline reminders" : "Enable deadline reminders"}
      </button>
      <p>
        {notice ||
          "Once a day while RwandaJobs is open, for saved listings closing within 48 hours."}
      </p>
    </div>
  );
}
