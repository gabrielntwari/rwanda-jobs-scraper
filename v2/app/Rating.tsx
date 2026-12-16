import { useEffect, useState } from "react";
import { Star } from "lucide-react";
type Score = { votes: number; average: number | null; mine: number | null };
export default function Rating() {
  const [score, update] = useState<Score>(),
    [hover, preview] = useState(0),
    [message, say] = useState(""),
    [busy, wait] = useState(false);
  async function load(stars?: number) {
    wait(true);
    try {
      const result = await fetch(
        "/api/rating",
        stars
          ? { method: "POST", headers: { "x-rj-stars": String(stars) } }
          : { cache: "no-store" },
      );
      if (result.status === 401) {
        say("login");
        return;
      }
      if (!result.ok) throw Error();
      update(await result.json());
      say(stars ? "Thanks! Your rating is saved." : "");
    } catch {
      say("Ratings are temporarily unavailable. Please try again later.");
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
              " " +
              (score.votes === 1 ? "rating" : "ratings")
            : "Rate your experience with this site"}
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
              aria-pressed={score?.mine === n}
              onMouseEnter={() => preview(n)}
              onFocus={() => preview(n)}
              onBlur={() => preview(0)}
              onClick={() => load(n)}
            >
              <Star
                aria-hidden="true"
                className={n <= (hover || score?.mine || 0) ? "lit" : ""}
              />
            </button>
          ))}
        </div>
        <div aria-live="polite">
          {message === "login" ? (
            <>
              {" "}
              <a href="/alerts?mode=login&next=rating">Sign in</a> or{" "}
              <a href="/alerts?next=rating">create an account</a>, then return
              here to rate.
            </>
          ) : (
            message ||
            (score?.mine
              ? "Select a star to change your rating."
              : "One rating per account")
          )}
        </div>
      </div>
    </aside>
  );
}
