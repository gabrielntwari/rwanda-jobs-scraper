import Editor from "./Editor";
import "./talent.css";
export const metadata = {
  title: "Talent profile | JobEntra",
  robots: { index: false, follow: false },
  alternates: { canonical: "https://jobentra.pages.dev/talent/" },
  manifest: "/manifest.webmanifest",
  icons: { icon: "/icon.svg", apple: "/apple-touch-icon.png" },
};
export default function Talent() {
  return <Editor />;
}
