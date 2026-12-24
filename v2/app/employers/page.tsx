import Hub from "./Hub";
import "../talent/talent.css";
import "./hub.css";
export const metadata = {
  title: "Employer dashboard | JobEntra",
  robots: { index: false, follow: false },
  alternates: { canonical: "https://jobentra.pages.dev/employers/" },
};
export default function Employers() {
  return <Hub />;
}
