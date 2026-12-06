import { clsx, type ClassValue } from "clsx";
import { twMerge } from "tailwind-merge";

/** Joins class names and resolves Tailwind conflicts (the last class wins). */
export function cn(...inputs: ClassValue[]): string {
  return twMerge(clsx(inputs));
}

/** The sidebar's server label: `local` for a loopback host, else the host itself. */
export function serverLabel(host: string, hostname: string): string {
  return ["127.0.0.1", "localhost", "[::1]", "::1"].includes(hostname) ? "local" : host;
}
