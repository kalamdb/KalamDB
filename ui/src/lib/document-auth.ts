export type DocumentAuthMode = "setup" | "login";

function parseAuthMode(value: string | null | undefined): DocumentAuthMode | null {
  if (value === "setup" || value === "login") {
    return value;
  }
  return null;
}

/**
 * Auth screen chosen by the Admin UI document.
 *
 * The server sets `X-Kalam-Auth` on the HTML response and copies that value
 * into `<meta name="kalam-auth">`, because page script cannot read the headers
 * of the navigation that loaded the document.
 */
export function documentAuthMode(): DocumentAuthMode | null {
  if (typeof document === "undefined") {
    return null;
  }
  return parseAuthMode(document.querySelector('meta[name="kalam-auth"]')?.getAttribute("content"));
}

/** `true` for the first-run wizard, `false` for login, `null` when the document is unstamped. */
export function documentNeedsSetup(): boolean | null {
  const mode = documentAuthMode();
  if (mode === "setup") {
    return true;
  }
  if (mode === "login") {
    return false;
  }
  return null;
}
