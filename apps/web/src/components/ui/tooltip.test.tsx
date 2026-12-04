import { cleanup, render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, expect, it, vi } from "vitest";
import { RefreshCw } from "lucide-react";
import { InfoNote } from "./info-note";
import { IconButton } from "./icon-button";

afterEach(cleanup);

it("reduces the info trigger and glyph by 1.5x while retaining its borderless theme background", () => {
  render(<InfoNote>Подробности</InfoNote>);
  const button = screen.getByRole("button", { name: "Пояснение" });
  expect(button).toHaveClass("size-7", "border-0", "bg-muted/60");
  expect(button.querySelector('[aria-hidden="true"]')).toHaveClass("text-base");
  expect(button.querySelector("svg")).toBeNull();
});

it("reveals info on hover, links its accessible description and dismisses on Escape", async () => {
  const user = userEvent.setup();
  render(<InfoNote>Общая остановка сохраняет историю.</InfoNote>);
  expect(screen.queryByText("Общая остановка сохраняет историю.")).not.toBeInTheDocument();
  await user.hover(screen.getByRole("button", { name: "Пояснение" }));
  expect(screen.getByRole("tooltip")).toHaveTextContent("Общая остановка сохраняет историю.");
  expect(screen.getByRole("button")).toHaveAttribute("aria-describedby", screen.getByRole("tooltip").id);
  await user.keyboard("{Escape}");
  expect(screen.queryByRole("tooltip")).not.toBeInTheDocument();
});

it("supports keyboard focus, touch clicks and cleans up its portal on unmount", async () => {
  const user = userEvent.setup();
  const view = render(<InfoNote label="Справка">Подробности</InfoNote>);
  await user.tab();
  expect(screen.getByRole("tooltip")).toHaveTextContent("Подробности");
  await user.keyboard("{Escape}");
  expect(screen.queryByRole("tooltip")).not.toBeInTheDocument();
  await user.click(screen.getByRole("button"));
  expect(screen.getByRole("tooltip")).toBeInTheDocument();
  view.unmount();
  expect(screen.queryByRole("tooltip")).not.toBeInTheDocument();
});

it("dismisses before a parent's document capture listener and releases Escape after closing", async () => {
  const dismiss = vi.fn();
  document.addEventListener("keydown", dismiss, true);
  try {
    const user = userEvent.setup();
    render(<InfoNote label="Справка">Подробности</InfoNote>);
    await user.click(screen.getByRole("button", { name: "Справка" }));
    await user.keyboard("{Escape}");
    expect(screen.queryByRole("tooltip")).not.toBeInTheDocument();
    expect(dismiss).not.toHaveBeenCalled();
    await user.keyboard("{Escape}");
    expect(dismiss).toHaveBeenCalledTimes(1);
  } finally { document.removeEventListener("keydown", dismiss, true); }
});

it("keeps an icon action named without visible text", async () => {
  render(<IconButton label="Обновить статус" icon={RefreshCw} />);
  const button = screen.getByRole("button", { name: "Обновить статус" });
  expect(button).toHaveClass("size-9");
  expect(button.textContent).toBe("");
  await userEvent.hover(button);
  expect(screen.getByRole("tooltip")).toHaveTextContent("Обновить статус");
});

it("places an upward tooltip above the trigger rather than over its click target", async () => {
  render(<IconButton label="Настроить" icon={RefreshCw} />);
  const button = screen.getByRole("button", { name: "Настроить" });
  vi.spyOn(button.parentElement!, "getBoundingClientRect").mockReturnValue(new DOMRect(100, window.innerHeight - 40, 36, 36));
  await userEvent.hover(button);
  expect(screen.getByRole("tooltip")).toHaveClass("bottom-[var(--tooltip-offset)]");
  expect(screen.getByRole("tooltip").style.getPropertyValue("--tooltip-offset")).toBe("48px");
});

it("animates only explicitly pending icon actions without leaking the option into DOM attributes", () => {
  const view = render(<IconButton label="Обновить" icon={RefreshCw} />);
  const button = screen.getByRole("button", { name: "Обновить" });
  expect(button.querySelector("svg")).toHaveClass("size-4");
  expect(button.querySelector("svg")).not.toHaveClass("motion-safe:animate-spin");
  view.rerender(<IconButton label="Обновить" icon={RefreshCw} spinning disabled aria-busy />);
  expect(button).toBeDisabled(); expect(button).toHaveAttribute("aria-busy", "true");
  expect(button.querySelector("svg")).toHaveClass("size-4", "motion-safe:animate-spin");
  expect(button).not.toHaveAttribute("spinning");
});
