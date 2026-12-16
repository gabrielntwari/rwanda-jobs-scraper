import { useEffect, useRef, useState } from "react";
import { Copy, X, Share2, ArrowUpRight } from "lucide-react";

export default function ShareListing({
  title,
  url,
  close,
}: {
  title: string;
  url: string;
  close: () => void;
}) {
  const dialog = useRef<HTMLDialogElement>(null);
  const [message, setMessage] = useState("");
  const [native, setNative] = useState(false);
  useEffect(() => {
    dialog.current?.showModal();
    setNative(typeof navigator.share === "function");
  }, []);
  const encoded = encodeURIComponent(url);
  const networks = [
    [
      "WhatsApp",
      "https://wa.me/?text=" + encodeURIComponent(title + " " + url),
    ],
    [
      "LinkedIn",
      "https://www.linkedin.com/sharing/share-offsite/?url=" + encoded,
    ],
    ["Facebook", "https://www.facebook.com/sharer/sharer.php?u=" + encoded],
  ];
  async function copy() {
    try {
      await navigator.clipboard.writeText(url);
      setMessage("Link copied");
    } catch {
      dialog.current?.querySelector("input")?.select();
      setMessage("Select and copy the link above.");
    }
  }
  return (
    <dialog
      className="share-listing"
      ref={dialog}
      aria-labelledby="share-heading"
      onClose={close}
    >
      <div className="line">
        <strong id="share-heading">Share listing</strong>
        <button aria-label="Close" onClick={() => dialog.current?.close()}>
          <X />
        </button>
      </div>
      <p>{title}</p>
      {networks.map(([label, href]) => (
        <a key={label} href={href} target="_blank" rel="noopener noreferrer">
          {label}
          <ArrowUpRight />
        </a>
      ))}
      {native && (
        <button
          onClick={async () => {
            try {
              await navigator.share({ title, url });
            } catch (e) {
              if ((e as Error).name !== "AbortError")
                setMessage("Use Copy link to share this listing.");
            }
          }}
        >
          More apps <Share2 />
        </button>
      )}
      <input
        aria-label="Listing link"
        readOnly
        value={url}
        onFocus={(event) => event.target.select()}
      />
      <button className="copy-listing" onClick={copy}>
        <Copy /> Copy link
      </button>
      <div role="status">{message}</div>
    </dialog>
  );
}
