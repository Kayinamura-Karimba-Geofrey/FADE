import type { Metadata } from "next";
import "./globals.css";
import Providers from "./providers";
import Workspace from "@/components/workspace";

export const metadata: Metadata = {
  title: { default: "FADE Analyst Console", template: "%s | FADE" },
  description:
    "Analyst console for reviewing mobile-money fraud and anomalies.",
};

export default function RootLayout({
  children,
}: {
  children: React.ReactNode;
}) {
  return (
    <html lang="en">
      <body>
        <a href="#main" className="skip-link">
          Skip to content
        </a>
        <Providers>
          <Workspace>{children}</Workspace>
        </Providers>
      </body>
    </html>
  );
}
