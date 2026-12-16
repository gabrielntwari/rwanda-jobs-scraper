import "@fontsource-variable/manrope";
import "./style.css";
const site = "https://rwandajobs.pages.dev";
const title = "Rwanda Jobs – Latest Jobs in Rwanda, Internships & Tenders";
const description =
  "Find jobs, internships, consultancies and tenders in Kigali and across Rwanda. Compare deadlines, explore hiring trends and get free job alerts.";
export const metadata = {
  metadataBase: new URL(site),
  manifest: "./manifest.webmanifest",
  title,
  description,
  alternates: { canonical: site + "/" },
  icons: { apple: "./apple-touch-icon.png", icon: "./icon.svg" },
  appleWebApp: { capable: true, title: "RwandaJobs" },
  openGraph: {
    title,
    description,
    url: site + "/",
    siteName: "RwandaJobs",
    type: "website",
    images: ["/icon-512.png"],
  },
  twitter: { card: "summary", title, description, images: ["/icon-512.png"] },
};
export const viewport = { themeColor: "#101d38" };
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
              name: "RwandaJobs",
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
