import { afterEach, describe, expect, it, vi } from "vitest";
import { cleanup, fireEvent, render, screen, within } from "@testing-library/react";
import { Pagination } from "./pagination";

afterEach(cleanup);

describe("Pagination", () => {
  it("shows icon-only arrows with accessible names and disables the edges", () => {
    const onPrev = vi.fn();
    const onNext = vi.fn();
    render(<Pagination page={1} pages={5} onPrev={onPrev} onNext={onNext} />);
    const nav = screen.getByRole("navigation", { name: "Страницы" });
    const previous = within(nav).getByRole("button", { name: "Назад" });
    const next = within(nav).getByRole("button", { name: "Далее" });
    expect(previous).toBeDisabled();
    expect(next).toBeEnabled();
    expect(previous).toHaveTextContent("");
    expect(previous.querySelector("svg[aria-hidden='true']")).toBeInTheDocument();
    expect(next).toHaveTextContent("");
    expect(within(nav).queryByRole("combobox")).toBeNull();
    expect(screen.getByText("Страница 1 из 5")).toBeInTheDocument();
  });

  it("invokes navigation handlers and accepts a custom summary", () => {
    const onPrev = vi.fn();
    const onNext = vi.fn();
    render(<Pagination page={2} pages={5} onPrev={onPrev} onNext={onNext} summary="Найдено: 40" />);
    fireEvent.click(screen.getByRole("button", { name: "Назад" }));
    expect(onPrev).toHaveBeenCalledTimes(1);
    fireEvent.click(screen.getByRole("button", { name: "Далее" }));
    expect(onNext).toHaveBeenCalledTimes(1);
    expect(screen.getByText("Найдено: 40")).toBeInTheDocument();
    expect(screen.getByText("Страница 2 из 5")).toBeInTheDocument();
  });

  it("lists every page in the selector and jumps to the chosen one", () => {
    const onPage = vi.fn();
    render(<Pagination page={2} pages={3} onPrev={() => {}} onNext={() => {}} onPage={onPage} summary="Найдено: 40" />);
    const select = screen.getByRole("combobox", { name: "Страница" }) as HTMLSelectElement;
    expect(Array.from(select.options).map((option) => option.label)).toEqual(["1 из 3", "2 из 3", "3 из 3"]);
    expect(select.value).toBe("2");
    expect(screen.getByText("2 из 3")).toBeInTheDocument();
    expect(screen.queryByText("Страница 2 из 3")).toBeNull();
    fireEvent.change(select, { target: { value: "3" } });
    expect(onPage).toHaveBeenCalledTimes(1);
    expect(onPage).toHaveBeenCalledWith(3);
    expect(screen.getByText("Найдено: 40")).toBeInTheDocument();
  });

  it("disables the selector while both arrows are blocked and clamps the shown page", () => {
    const onPage = vi.fn();
    render(<Pagination page={9} pages={1} onPrev={() => {}} onNext={() => {}} onPage={onPage} prevDisabled nextDisabled />);
    const select = screen.getByRole("combobox", { name: "Страница" }) as HTMLSelectElement;
    expect(select).toBeDisabled();
    expect(select.value).toBe("1");
    expect(select.options).toHaveLength(1);
    expect(screen.getByRole("button", { name: "Назад" })).toBeDisabled();
    expect(screen.getByRole("button", { name: "Далее" })).toBeDisabled();
  });
});
