import "@fontsource-variable/manrope";
import "./style.css";
export const metadata = {
  manifest: "./manifest.webmanifest",
  title: "RwandaJobs · V2",
  description:
    "Discover opportunities and explore the labour market in Rwanda.",
};
export default function Layout({ children }: { children: React.ReactNode }) {
  return (
    <html lang="en">
      <body>{children}</body>
    </html>
  );
}
