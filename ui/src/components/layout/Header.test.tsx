// @vitest-environment jsdom

import { afterEach, describe, expect, it, vi } from "vitest";
import { cleanup, createEvent, fireEvent, render, screen } from "@testing-library/react";
import Header from "./Header";

vi.mock("@/lib/auth", () => ({
  useAuth: () => ({
    user: { username: "root", role: "system" },
    logout: vi.fn(),
  }),
}));

vi.mock("./BackendStatusIndicator", () => ({
  default: () => <div data-testid="backend-status-indicator">status</div>,
}));

vi.mock("./NotificationsDropdown", () => ({
  NotificationsDropdown: () => <div data-testid="notifications-dropdown">notifications</div>,
}));

vi.mock("./UserMenu", () => ({
  UserMenu: () => <div data-testid="user-menu">user</div>,
}));

/** Press Ctrl+K while the search box has the given layout boxes. */
function pressSearchShortcut(boxes: number) {
  render(<Header />);
  const search = screen.getByRole("searchbox", { hidden: true });
  vi.spyOn(search, "getClientRects").mockReturnValue({ length: boxes } as DOMRectList);
  const event = createEvent.keyDown(window, { key: "k", ctrlKey: true });
  fireEvent(window, event);
  return { search, event };
}

describe("Header", () => {
  afterEach(cleanup);

  it("focuses the search box on Ctrl+K", () => {
    const { search, event } = pressSearchShortcut(1);

    expect(event.defaultPrevented).toBe(true);
    expect(document.activeElement).toBe(search);
  });

  it("leaves Ctrl+K to the browser while the search box is hidden", () => {
    const { search, event } = pressSearchShortcut(0);

    expect(event.defaultPrevented).toBe(false);
    expect(document.activeElement).not.toBe(search);
  });

  it("renders the backend status indicator before notifications", () => {
    render(<Header />);

    const indicator = screen.getByTestId("backend-status-indicator");
    const notifications = screen.getByTestId("notifications-dropdown");

    expect(indicator.compareDocumentPosition(notifications) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
  });
});