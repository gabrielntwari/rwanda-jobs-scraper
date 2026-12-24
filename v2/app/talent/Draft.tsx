import { useEffect, useState } from "react";
const key = "jobentra:guest-tab:v1";
export default function Draft({
  profile,
  restore,
}: {
  profile: unknown;
  restore: (data: unknown) => void;
}) {
  const [on, enable] = useState(false),
    [pending, offer] = useState(false),
    [message, say] = useState("");
  function clear() {
    try {
      sessionStorage.removeItem(key);
      enable(false);
      offer(false);
      say("Tab copy cleared. Your editor is unchanged.");
    } catch {
      say("Could not clear browser storage. Clear site data on this device.");
    }
  }
  useEffect(() => {
    try {
      offer(!!sessionStorage.getItem(key));
    } catch {
      say("Browser storage is unavailable. Use Save file.");
    }
  }, []);
  useEffect(() => {
    if (!on) return;
    try {
      sessionStorage.setItem(key, JSON.stringify(profile));
      say("Saved in this tab. Use Save file before closing.");
    } catch {
      enable(false);
      say("Autosave failed. Download your draft before leaving.");
    }
  }, [on, profile]);
  return (
    <div className="draft-option">
      {pending ? (
        <>
          <b>Draft available in this tab</b>
          <button
            onClick={() => {
              try {
                restore(JSON.parse(sessionStorage.getItem(key) || "null"));
                offer(false);
                enable(true);
              } catch {
                say("Could not read this draft.");
              }
            }}
          >
            Restore draft
          </button>
          <button onClick={clear}>Discard tab copy</button>
        </>
      ) : (
        <label>
          <input
            type="checkbox"
            checked={on}
            onChange={(e) => (e.target.checked ? enable(true) : clear())}
          />{" "}
          Autosave in this tab
        </label>
      )}
      <span role="status">
        {message || "Optional on a personal device. No upload."}
      </span>
    </div>
  );
}
