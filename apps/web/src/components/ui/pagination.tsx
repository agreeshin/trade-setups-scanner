import type { ReactNode } from "react";
import { ChevronLeft, ChevronRight } from "lucide-react";
import { Button } from "./button";
import { Select } from "./select";
import { cn } from "../../lib/utils";

export interface PaginationProps {
  /** 1-based current page. */
  page: number;
  pages: number;
  onPrev: () => void;
  onNext: () => void;
  /** Jumps to a 1-based page; when provided the control also renders a page selector. */
  onPage?: (page: number) => void;
  prevDisabled?: boolean;
  nextDisabled?: boolean;
  summary?: ReactNode;
  label?: string;
  /** Accessible names of the arrow buttons. */
  prevLabel?: string;
  nextLabel?: string;
  className?: string;
}

/** Large page lists get a search field inside the selector so a far page can be typed instead of scrolled to. */
const SEARCHABLE_PAGES = 40;

export function Pagination({ page, pages, onPrev, onNext, onPage, prevDisabled, nextDisabled, summary, label = "Страницы", prevLabel = "Назад", nextLabel = "Далее", className }: PaginationProps) {
  const total = Math.max(1, Math.trunc(pages));
  const current = Math.min(Math.max(1, Math.trunc(page)), total);
  const atStart = prevDisabled ?? current <= 1;
  const atEnd = nextDisabled ?? current >= total;
  return (
    <nav aria-label={label} data-slot="pagination" className={cn("mt-4 flex min-h-8 flex-wrap items-center gap-2", className)}>
      <Button type="button" variant="outline" size="icon" className="size-8" aria-label={prevLabel} disabled={atStart} onClick={onPrev}>
        <ChevronLeft className="size-4" aria-hidden="true" />
      </Button>
      {onPage ? (
        <Select
          aria-label="Страница"
          value={String(current)}
          searchable={total > SEARCHABLE_PAGES}
          searchPlaceholder="Номер страницы…"
          disabled={atStart && atEnd}
          className="h-8 w-32"
          onChange={(event) => {
            const next = Number(event.currentTarget.value);
            if (Number.isInteger(next) && next >= 1 && next <= total && next !== current) onPage(next);
          }}
        >
          {Array.from({ length: total }, (_, index) => <option key={index + 1} value={String(index + 1)}>{`${index + 1} из ${total}`}</option>)}
        </Select>
      ) : (
        <span aria-live="polite" className="text-sm text-muted-foreground">{`Страница ${current} из ${total}`}</span>
      )}
      <Button type="button" variant="outline" size="icon" className="size-8" aria-label={nextLabel} disabled={atEnd} onClick={onNext}>
        <ChevronRight className="size-4" aria-hidden="true" />
      </Button>
      {summary && <span aria-live="polite" className="text-sm text-muted-foreground">{summary}</span>}
    </nav>
  );
}
