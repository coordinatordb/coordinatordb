import type { SVGProps } from "react";

type IconProps = SVGProps<SVGSVGElement>;

export function SunIcon(props: IconProps) {
  return (
    <svg viewBox="0 0 24 24" fill="none" aria-hidden="true" {...props}>
      <path stroke="currentColor" strokeLinecap="round" strokeLinejoin="round" d="M12 2V4M12 20V22M4 12H2M6.31412 6.31412L4.8999 4.8999M17.6859 6.31412L19.1001 4.8999M6.31412 17.69L4.8999 19.1042M17.6859 17.69L19.1001 19.1042M22 12H20M17 12C17 14.7614 14.7614 17 12 17C9.23858 17 7 14.7614 7 12C7 9.23858 9.23858 7 12 7C14.7614 7 17 9.23858 17 12Z" />
    </svg>
  );
}

export function MoonIcon(props: IconProps) {
  return (
    <svg viewBox="0 0 24 24" fill="none" aria-hidden="true" {...props}>
      <path stroke="currentColor" strokeLinecap="round" strokeLinejoin="round" d="M22 15.8442C20.6866 16.4382 19.2286 16.7688 17.6935 16.7688C11.9153 16.7688 7.23116 12.0847 7.23116 6.30654C7.23116 4.77135 7.5618 3.3134 8.15577 2C4.52576 3.64163 2 7.2947 2 11.5377C2 17.3159 6.68414 22 12.4623 22C16.7053 22 20.3584 19.4742 22 15.8442Z" />
    </svg>
  );
}

export function ChevronDownIcon(props: IconProps) {
  return (
    <svg viewBox="0 0 24 24" fill="none" aria-hidden="true" {...props}>
      <path stroke="currentColor" strokeLinecap="round" strokeLinejoin="round" d="M6 9L12 15L18 9" />
    </svg>
  );
}

export function PlusIcon(props: IconProps) {
  return (
    <svg viewBox="0 0 24 24" fill="none" aria-hidden="true" {...props}>
      <path stroke="currentColor" strokeLinecap="round" d="M12 5V19M5 12H19" />
    </svg>
  );
}

export function CloseIcon(props: IconProps) {
  return (
    <svg viewBox="0 0 24 24" fill="none" aria-hidden="true" {...props}>
      <path stroke="currentColor" strokeLinecap="round" d="M6 6L18 18M18 6L6 18" />
    </svg>
  );
}

/** Tree-node icon representing query execution plan inspection. */
export function PlanTreeIcon(props: IconProps) {
  return (
    <svg viewBox="0 0 24 24" fill="none" aria-hidden="true" {...props}>
      <rect x="3.5" y="3.5" width="6" height="4.5" rx="1.2" stroke="currentColor" />
      <rect x="14.5" y="5.5" width="6" height="4.5" rx="1.2" stroke="currentColor" />
      <rect x="14.5" y="14" width="6" height="4.5" rx="1.2" stroke="currentColor" />
      <path
        stroke="currentColor"
        strokeLinecap="round"
        strokeLinejoin="round"
        d="M6.5 8V16.25H14.5M6.5 11.25H10.5V7.75H14.5"
      />
    </svg>
  );
}

/** Right-pointing chevron for collapsible tree nodes and detail drawers. */
export function ChevronRightIcon(props: IconProps) {
  return (
    <svg viewBox="0 0 24 24" fill="none" aria-hidden="true" {...props}>
      <path stroke="currentColor" strokeLinecap="round" strokeLinejoin="round" d="M9 6L15 12L9 18" />
    </svg>
  );
}

/** Clipboard copy icon for exporting JSON plans. */
export function CopyIcon(props: IconProps) {
  return (
    <svg viewBox="0 0 24 24" fill="none" aria-hidden="true" {...props}>
      <rect x="9" y="9" width="11" height="11" rx="2" stroke="currentColor" />
      <path
        stroke="currentColor"
        strokeLinecap="round"
        strokeLinejoin="round"
        d="M15 9V6A2 2 0 0 0 13 4H6A2 2 0 0 0 4 6V13A2 2 0 0 0 6 15H9"
      />
    </svg>
  );
}

/** Checkmark icon for copy confirmation. */
export function CheckIcon(props: IconProps) {
  return (
    <svg viewBox="0 0 24 24" fill="none" aria-hidden="true" {...props}>
      <path stroke="currentColor" strokeLinecap="round" strokeLinejoin="round" d="M5 13L9.5 17.5L19 7" />
    </svg>
  );
}

/** Warning triangle icon for misestimates, spill alerts, and shard skew. */
export function AlertTriangleIcon(props: IconProps) {
  return (
    <svg viewBox="0 0 24 24" fill="none" aria-hidden="true" {...props}>
      <path
        stroke="currentColor"
        strokeLinecap="round"
        strokeLinejoin="round"
        d="M12 3.5L21 19.5H3L12 3.5ZM12 9.5V13.5M12 16.75H12.01"
      />
    </svg>
  );
}

/** Play icon for running query analysis. */
export function PlayIcon(props: IconProps) {
  return (
    <svg viewBox="0 0 24 24" fill="none" aria-hidden="true" {...props}>
      <path
        fill="currentColor"
        d="M7.5 5.4C7.5 4.6 8.37 4.11 9.05 4.53L19.1 10.63C19.76 11.03 19.76 11.97 19.1 12.37L9.05 18.47C8.37 18.89 7.5 18.4 7.5 17.6V5.4Z"
      />
    </svg>
  );
}

