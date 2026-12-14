import { Radio, Share2, SquareTerminal, Braces, type LucideIcon } from "lucide-react";
import { NavLink } from "react-router-dom";
import { Badge } from "@/components/ui/badge";
import { cn } from "@/lib/utils";

const stackUrl = `${import.meta.env.BASE_URL}branding/kalamdb-stack.webp`;

interface HeroLink {
  name: string;
  href: string;
  icon: LucideIcon;
  position: string;
}

const HERO_LINKS: HeroLink[] = [
  { name: "SQL", href: "/sql", icon: SquareTerminal, position: "left-[68px] top-[98px]" },
  { name: "Live updates", href: "/live-queries", icon: Radio, position: "left-[360px] top-[42px]" },
  { name: "Table changes", href: "/streaming/topics", icon: Share2, position: "left-[360px] top-[98px]" },
  { name: "Save result", href: "/functions", icon: Braces, position: "left-[360px] top-[154px]" },
];

const ARROWS = [
  "M12,114 H126 M120,109 L126,114 L120,119",
  "M276,58 H448 M442,53 L448,58 L442,63",
  "M276,114 H448 M442,109 L448,114 L442,119",
  "M448,138 H276 M282,133 L276,138 L282,143",
];

function HeroLinkBadge({ link, className }: { link: HeroLink; className?: string }) {
  return (
    <Badge
      asChild
      variant="secondary"
      className={cn(
        "bg-[var(--kdb-accent-soft)] text-[var(--kdb-accent-strong)] ring-1 ring-[var(--kdb-accent-line)] [a]:hover:bg-[var(--kdb-accent-line)]",
        className,
      )}
    >
      <NavLink to={link.href}>
        <link.icon data-icon="inline-start" />
        {link.name}
      </NavLink>
    </Badge>
  );
}

export function HeroLinks({ className }: { className?: string }) {
  return (
    <div className={cn("flex flex-wrap gap-2", className)}>
      {HERO_LINKS.map((link) => (
        <HeroLinkBadge key={link.name} link={link} />
      ))}
    </div>
  );
}

export function HeroGraphic({ className }: { className?: string }) {
  return (
    <div className={cn("relative h-[188px] w-[460px]", className)}>
      <svg
        viewBox="0 0 460 188"
        className="absolute inset-0 size-full"
        fill="none"
        stroke="var(--kdb-accent)"
        strokeWidth={1.5}
        strokeLinecap="round"
        strokeLinejoin="round"
        aria-hidden
      >
        {ARROWS.map((path) => (
          <path key={path} d={path} />
        ))}
      </svg>
      <img
        src={stackUrl}
        alt="KalamDB serves SQL tables, live queries and durable topics from one engine"
        width={566}
        height={556}
        className="absolute left-[98px] top-0 h-[200px] w-auto max-w-none"
      />
      {HERO_LINKS.map((link) => (
        <HeroLinkBadge
          key={link.name}
          link={link}
          className={cn("absolute -translate-x-1/2 -translate-y-1/2", link.position)}
        />
      ))}
    </div>
  );
}
