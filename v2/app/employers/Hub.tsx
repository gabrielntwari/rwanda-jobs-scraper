"use client";
import { useEffect, useState } from "react";
import {
  BriefcaseBusiness,
  UsersRound,
  ArrowRight,
  ShieldCheck,
} from "lucide-react";
import { Directory } from "../talent/Editor";

type Status = {
  signedIn: boolean;
  verified?: boolean;
  admin?: boolean;
  recruiter?: boolean;
  jobs?: { title: string; company: string; status: string; deadline: string }[];
};
export default function Hub() {
  const [account, setAccount] = useState<Status | null>(null);
  const [failed, setFailed] = useState(false);
  useEffect(() => {
    const controller = new AbortController();
    fetch("/api/talent", {
      method: "POST",
      cache: "no-store",
      signal: controller.signal,
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ action: "employerStatus" }),
    })
      .then(async (response) => {
        if (!response.ok) throw Error();
        const data = await response.json();
        if (typeof data.signedIn !== "boolean") throw Error();
        setAccount(data);
      })
      .catch(() => {
        if (!controller.signal.aborted) setFailed(true);
      });
    return () => controller.abort();
  }, []);
  const [stage, select] = useState("");
  const eligible = account?.jobs?.some((j) => j.status === "Approved");
  return (
    <div className="tp hiring">
      <div className="tp-head">
        <div>
          <a href="/">
            <img
              width="148"
              height="32"
              alt="JobEntra"
              src="/jobentra-dark.svg"
            />
          </a>
          <a href="/">Browse jobs</a>
        </div>
      </div>
      <main>
        <div className="hire-intro">
          <div>
            <small>JOBENTRA FOR EMPLOYERS</small>
            <h1>Employer dashboard</h1>
            <p>
              Post a vacancy for free and find candidates who choose to share
              their CV.
            </p>
          </div>
          <a className="hire-action" href="/vacancies">
            Submit a vacancy <ArrowRight size={17} />
          </a>
        </div>
        <div role="status" className="hire-state">
          {failed ? (
            <>
              Account unavailable. <a href="/employers/">Try again</a>
            </>
          ) : !account ? (
            "Checking account…"
          ) : !account.signedIn ? (
            <>
              <a href="/vacancies?mode=login">Sign in</a> to track submissions
              or <a href="/vacancies">create an account</a>.
            </>
          ) : !account.verified ? (
            <a href="/vacancies">Verify your email to submit a vacancy</a>
          ) : (
            <>
              <ShieldCheck size={18} /> Email verified ·{" "}
              <a href="/vacancies">Manage submissions</a>
              {account.admin && (
                <a href="/vacancies?reviews#reviews">Review vacancies →</a>
              )}
            </>
          )}
        </div>
        <div className="hire-grid">
          <div className="hire-panel">
            <h2>
              <BriefcaseBusiness /> Your vacancies
            </h2>
            {account?.jobs?.length ? (
              <>
                <p>Latest 50 submissions · Deadlines in Rwanda time</p>
                <div className="stage-counts">
                  {["", ...new Set(account.jobs.map((j) => j.status))].map(
                    (status) => (
                      <button
                        key={status}
                        aria-pressed={stage === status}
                        onClick={() => select(status)}
                      >
                        {status || "All"} ·{" "}
                        {
                          account.jobs?.filter(
                            (j) => !status || j.status === status,
                          ).length
                        }
                      </button>
                    ),
                  )}
                </div>
                {account.jobs
                  .filter((j) => !stage || j.status === stage)
                  .map((job, i) => (
                    <div className="hire-job" key={i}>
                      <small data-state={job.status}>{job.status}</small>
                      <h3>{job.title}</h3>
                      <p>
                        {job.company} · {job.deadline}
                      </p>
                      {job.status === "Approved" && (
                        <a href={"/?q=" + encodeURIComponent(job.title)}>
                          Find in job search →
                        </a>
                      )}
                    </div>
                  ))}
                <p>
                  After approval, refresh the job list to see new vacancies. Use
                  Manage submissions to withdraw a listing.
                </p>
              </>
            ) : (
              <>
                {account?.verified && (
                  <strong>No vacancies submitted yet.</strong>
                )}
                <p>
                  Include the employer name, job title, location, official HTTPS
                  application link and closing date.
                </p>
                <p>
                  We review submissions before publication. Your account email
                  stays private.
                </p>
              </>
            )}
          </div>
          <div className="hire-panel">
            <h2>
              <UsersRound /> Find talent
            </h2>
            <p>
              Only candidates who opt in appear here. Contact details are
              optional. Use shared information only for recruitment.
            </p>
            {!account?.recruiter && (
              <>
                <h3>
                  {eligible ? "Request a hiring review" : "How to get access"}
                </h3>
                <p>
                  Verify your email and get a vacancy approved. Then send your
                  company name, vacancy title and role from your work email. An
                  administrator checks your hiring authority separately.
                </p>
                <a href="mailto:rwandajobsalerts@gmail.com?subject=JobEntra%20employer%20access">
                  Request access by email →
                </a>
              </>
            )}
            {account?.admin && (
              <p>
                As an administrator, you can review eligible employers below.
                Confirm their identity independently.
              </p>
            )}
          </div>
        </div>
        {(account?.admin || account?.recruiter) && (
          <Directory
            expanded
            admin={!!account.admin}
            recruiter={!!account.recruiter}
          />
        )}
      </main>
    </div>
  );
}
