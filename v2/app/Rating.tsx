import { useEffect, useState, useRef } from "react";
import { Star } from "lucide-react";
type Score = {
  votes: number;
  average: number | null;
  mine: number | null;
  note: string;
  signedIn: boolean;
  siteKey: string;
};
type Widget = {
  render: (el: HTMLElement, options: Record<string, unknown>) => string;
  remove: (id: string) => void;
};
export default function Rating() {
  const [score, update] = useState<Score>(),
    [hover, preview] = useState(0),
    [stars, choose] = useState(0),
    [note, write] = useState(""),
    [busy, wait] = useState(false),
    [message, say] = useState(""),
    [token, setToken] = useState(""),
    [attempt, retry] = useState(0);
  const box = useRef<HTMLDivElement>(null);
  const editing = stars > 0,
    key = score?.siteKey;
  useEffect(() => {
    if (!key || !editing || !box.current) return;
    const el = box.current;
    let id: string | undefined;
    const widget = () => (window as Window & { turnstile?: Widget }).turnstile;
    const show = () => {
      id = widget()?.render(el, {
        sitekey: key,
        action: "rating",
        size: "flexible",
        callback: setToken,
        "expired-callback": () => setToken(""),
        "error-callback": () => {
          setToken("");
          say("Security check unavailable. Please reload.");
        },
      });
    };
    const script = document.createElement("script");
    if (widget()) show();
    else {
      script.src =
        "https://challenges.cloudflare.com/turnstile/v0/api.js?render=explicit";
      script.onload = show;
      script.onerror = () => say("Security check unavailable. Please reload.");
      document.head.append(script);
    }
    return () => {
      script.onload = null;
      script.remove();
      if (id) widget()?.remove(id);
      setToken("");
    };
  }, [key, editing, attempt]);
  async function load(save = false) {
    wait(true);
    try {
      const res = await fetch(
        "/api/rating",
        save
          ? {
              method: "POST",
              headers: {
                "x-rj-stars": String(stars),
                "x-rj-note": encodeURIComponent(note.trim()),
                "x-rj-challenge": token,
              },
            }
          : { cache: "no-store" },
      );
      if (!res.ok) {
        say(
          res.status === 429
            ? "Too many ratings. Please try again in an hour."
            : "Could not load or save your rating. Try again.",
        );
        retry((x) => x + 1);
        return;
      }
      const data: Score = await res.json();
      update(data);
      write(data.note || "");
      choose(0);
      preview(0);
      say(save ? "Thanks! Your rating is saved." : "");
    } catch {
      say("Ratings are temporarily unavailable. Please try again.");
      retry((x) => x + 1);
    } finally {
      wait(false);
    }
  }
  useEffect(() => {
    void load();
  }, []);
  return (
    <aside className="wrap rating" aria-label="Rate RwandaJobs" id="rating">
      <div>
        <h3>How useful is RwandaJobs?</h3>
        <div>
          {score?.votes
            ? score.average?.toFixed(1) +
              " out of 5 · " +
              score.votes +
              (score.votes === 1 ? " rating" : " ratings")
            : "Be the first to rate this site"}
        </div>
      </div>
      <div>
        <div
          role="group"
          aria-label="Your rating"
          className="stars"
          onMouseLeave={() => preview(0)}
        >
          {[1, 2, 3, 4, 5].map((n) => (
            <button
              key={n}
              disabled={busy}
              aria-label={n + " out of 5 stars"}
              aria-pressed={(stars || score?.mine) === n}
              onMouseEnter={() => preview(n)}
              onFocus={() => preview(n)}
              onBlur={() => preview(0)}
              onClick={() => {
                choose(n);
                say("");
              }}
            >
              <Star
                aria-hidden="true"
                className={
                  n <= (hover || stars || score?.mine || 0) ? "lit" : ""
                }
              />
            </button>
          ))}
        </div>
        <div aria-live="polite">
          {message ||
            (score?.mine
              ? "Select a star to update your rating."
              : score?.signedIn
                ? "One rating per account"
                : "No sign-in required · One rating per browser")}
        </div>
      </div>
      {editing && (
        <form
          className="review-form"
          onSubmit={(e) => {
            e.preventDefault();
            void load(true);
          }}
        >
          <label>
            Feedback (optional)
            <textarea
              maxLength={500}
              rows={3}
              disabled={busy}
              value={note}
              onChange={(e) => write(e.target.value)}
              placeholder="What worked well or could be improved?"
            />
          </label>
          <small>
            Only admins can read submitted feedback. Avoid personal details.{" "}
            {note.length}/500
          </small>
          {!score?.signedIn && (
            <small>
              We use a cookie to remember your rating on this browser.
            </small>
          )}
          <div ref={box} />
          <div>
            <button
              type="submit"
              disabled={busy || !score || (!!key && !token)}
            >
              {busy
                ? "Saving…"
                : score?.mine
                  ? "Update rating"
                  : "Submit rating"}
            </button>
            <button
              type="button"
              disabled={busy}
              onClick={() => {
                choose(0);
                write(score?.note || "");
                say("");
              }}
            >
              Cancel
            </button>
          </div>
        </form>
      )}
    </aside>
  );
}
