"use client";
import { useEffect, useState, useRef } from "react";
type Offer = Event & { prompt: () => Promise<void> };
export default function Install() {
  const [offer, setOffer] = useState<Offer | null>(null);
  const [installed, setInstalled] = useState(false);
  const dialog = useRef<HTMLDialogElement>(null);
  useEffect(() => {
    const ready = (e: Event) => {
      e.preventDefault();
      setOffer(e as Offer);
    };
    const done = () => setInstalled(true);
    if (
      matchMedia("(display-mode: standalone)").matches ||
      (navigator as Navigator & { standalone?: boolean }).standalone
    )
      done();
    window.addEventListener("beforeinstallprompt", ready);
    window.addEventListener("appinstalled", done);
    return () => {
      window.removeEventListener("beforeinstallprompt", ready);
      window.removeEventListener("appinstalled", done);
    };
  }, []);
  if (installed) return null;
  return (
    <>
      <button
        onClick={async () => {
          if (offer) {
            setOffer(null);
            try {
              await offer.prompt();
              return;
            } catch {}
          }
          dialog.current?.showModal();
        }}
      >
        Install RwandaJobs
      </button>
      <dialog className="install" ref={dialog} aria-labelledby="install-title">
        <h2 id="install-title">Install RwandaJobs</h2>
        <p>
          <b>Android</b> · Open this page in Chrome, tap ⋮ and select Install
          app or Add to Home screen.
        </p>
        <p>
          <b>iPhone or iPad</b> · In Safari, tap Share, then Add to Home Screen.
          Choose Open as Web App if shown and tap Add.
        </p>
        <p>
          <b>Desktop</b> · Use the install icon in Chrome or Edge’s address bar
          if available.
        </p>
        <form method="dialog">
          <button>Close</button>
        </form>
      </dialog>
    </>
  );
}
