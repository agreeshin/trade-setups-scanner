import * as React from "react";
import * as DialogPrimitive from "@radix-ui/react-dialog";
import { cn } from "../../lib/utils";

type DialogContentProps = React.ComponentPropsWithoutRef<typeof DialogPrimitive.Content>;

export const Dialog = DialogPrimitive.Root;
export const DialogTrigger = DialogPrimitive.Trigger;
export const DialogClose = DialogPrimitive.Close;

export function DialogContent({ className, children, ...props }: DialogContentProps) {
  return <DialogPrimitive.Portal>
    {/* Each complete layer shares one stacking context; a later overlay blurs earlier dialogs too. */}
    <DialogPrimitive.Overlay data-slot="dialog-overlay" className="fixed inset-0 z-50 overflow-hidden bg-black/40 backdrop-blur-[1.5px]">
    <div data-slot="dialog-viewport" className="flex h-dvh items-center justify-center p-4 sm:p-6">
    {/* The content box is the only scroller and carries no top padding, so the sticky header and the
        close control pin to the same edge in every browser; children never shrink below their height. */}
    <DialogPrimitive.Content data-slot="dialog-content" className={cn("relative flex max-h-[calc(100dvh-2rem)] w-full min-w-0 max-w-lg shrink-0 flex-col gap-4 overflow-y-auto overscroll-contain rounded-xl border border-input/60 bg-card px-5 pb-5 text-sm shadow-card [&>*]:shrink-0 sm:max-h-[calc(100dvh-3rem)] sm:px-6 sm:pb-6", className)} {...props}>
      {children}
      {/* Last in DOM so the first field keeps the initial focus and tab order; first in flex order so it sits in the sticky corner. */}
      <DialogPrimitive.Close aria-label="Закрыть" className="sticky top-3 z-20 order-first -mb-14 mt-3 inline-flex size-7 shrink-0 items-center justify-center self-end rounded-md text-muted-foreground transition-colors hover:bg-accent hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring">✕</DialogPrimitive.Close>
    </DialogPrimitive.Content>
    </div>
    </DialogPrimitive.Overlay>
  </DialogPrimitive.Portal>;
}

export function DialogHeader({ className, ...props }: React.HTMLAttributes<HTMLDivElement>) {
  return <div data-slot="dialog-header" className={cn("sticky top-0 z-10 -mx-5 grid gap-1.5 bg-card px-5 pb-6 pr-8 pt-5 sm:-mx-6 sm:px-6 sm:pb-7 sm:pt-6", className)} {...props} />;
}

export function DialogTitle({ className, ...props }: React.ComponentPropsWithoutRef<typeof DialogPrimitive.Title>) {
  return <DialogPrimitive.Title className={cn("text-base font-semibold leading-tight tracking-tight", className)} {...props} />;
}

export function DialogDescription({ className, ...props }: React.ComponentPropsWithoutRef<typeof DialogPrimitive.Description>) {
  return <DialogPrimitive.Description className={cn("text-sm text-muted-foreground", className)} {...props} />;
}
