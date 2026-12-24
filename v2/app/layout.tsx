import "@fontsource-variable/manrope";
import "./style.css";
import "./board.css";
const site = "https://jobentra.pages.dev";
const title = "JobEntra – Latest Jobs in Rwanda, Internships & Tenders";
const description =
  "Find jobs, internships, consultancies and tenders in Kigali and across Rwanda. Compare deadlines, track applications and get free job alerts.";
export const metadata = {
  metadataBase: new URL(site),
  manifest: "./manifest.webmanifest",
  title,
  description,
  alternates: { canonical: site + "/" },
  icons: { apple: "./apple-touch-icon.png", icon: "./icon.svg" },
  appleWebApp: { capable: true, title: "JobEntra" },
  openGraph: {
    title,
    description,
    url: site + "/",
    siteName: "JobEntra",
    type: "website",
    images: ["/jobentra-share.png"],
  },
  twitter: { card: "summary_large_image", title, description, images: ["/jobentra-share.png"] },
};
export const viewport = { themeColor: "#081C40" };
export default function Layout({ children }: { children: React.ReactNode }) {
  return (
    <html lang="en">
      <body>
        <script
          type="application/ld+json"
          dangerouslySetInnerHTML={{
            __html: JSON.stringify({
              "@context": "https://schema.org",
              "@type": "WebSite",
              name: "JobEntra",
              url: site + "/",
              description,
              inLanguage: "en",
            }),
          }}
        />
        {children}
      </body>
    </html>
  );
}
