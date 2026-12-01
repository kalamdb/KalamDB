// @vitest-environment jsdom

import { afterEach, describe, expect, it } from "vitest";
import { documentAuthMode, documentNeedsSetup } from "./document-auth";

describe("documentAuthMode", () => {
  afterEach(() => {
    document.head.querySelector('meta[name="kalam-auth"]')?.remove();
  });

  it("reads the auth mode from the HTML document", () => {
    const meta = document.createElement("meta");
    meta.name = "kalam-auth";
    meta.content = "setup";
    document.head.appendChild(meta);

    expect(documentAuthMode()).toBe("setup");
    expect(documentNeedsSetup()).toBe(true);
  });

  it("treats a login stamp as an already configured server", () => {
    const meta = document.createElement("meta");
    meta.name = "kalam-auth";
    meta.content = "login";
    document.head.appendChild(meta);

    expect(documentNeedsSetup()).toBe(false);
  });

  it("returns null when the server did not stamp the document", () => {
    expect(documentAuthMode()).toBeNull();
    expect(documentNeedsSetup()).toBeNull();
  });
});
