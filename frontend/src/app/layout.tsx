import type { Metadata } from "next";
import "./globals.css";

export const metadata: Metadata = {
  title: "Bus Bunching Radar — Control Room",
  description: "Real-time bus bunching detection and optimal hold control powered by Zeliot Condense & ui-builder",
};

export default function RootLayout({ children }: { children: React.ReactNode }) {
  return (
    <html lang="en" className="dark">
      <head>
        <link rel="stylesheet" href="https://unpkg.com/leaflet@1.9.4/dist/leaflet.css" />
      </head>
      <body className="min-h-screen bg-[#05080f] text-slate-100 antialiased">{children}</body>
    </html>
  );
}
