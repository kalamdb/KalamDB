import { useRef, type RefObject } from "react";
import { useReducedMotion } from "motion/react";
import { Radio, Share2, SquareTerminal, Braces, type LucideIcon } from "lucide-react";
import { NavLink } from "react-router-dom";
import { AnimatedBeam } from "@/components/ui/animated-beam";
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
  { name: "SQL", href: "/sql", icon: SquareTerminal, position: "left-[68px] top-[104px]" },
  { name: "Live updates", href: "/live-queries", icon: Radio, position: "left-[378px] top-[48px]" },
  { name: "Table changes", href: "/streaming/topics", icon: Share2, position: "left-[378px] top-[104px]" },
  { name: "Save result", href: "/functions", icon: Braces, position: "left-[378px] top-[180px]" },
];

interface Arrow {
  y: number;
  left: number;
  right: number;
  reverse?: boolean;
  delay: number;
}

const ARROWS: Arrow[] = [
  { y: 124, left: 10, right: 126, delay: 0 },
  { y: 68, left: 286, right: 470, delay: 0.8 },
  { y: 124, left: 286, right: 470, delay: 1.6 },
  { y: 160, left: 286, right: 470, reverse: true, delay: 2.4 },
];

function arrowPath({ y, left, right, reverse }: Arrow) {
  return reverse
    ? `M${right},${y} H${left} M${left + 6},${y - 5} L${left},${y} L${left + 6},${y + 5}`
    : `M${left},${y} H${right} M${right - 6},${y - 5} L${right},${y} L${right - 6},${y + 5}`;
}

function ArrowBeam({ arrow, containerRef }: { arrow: Arrow; containerRef: RefObject<HTMLDivElement | null> }) {
  const fromRef = useRef<HTMLSpanElement>(null);
  const toRef = useRef<HTMLSpanElement>(null);

  return (
    <>
      <span ref={fromRef} className="absolute size-0" style={{ left: arrow.left, top: arrow.y }} />
      <span ref={toRef} className="absolute size-0" style={{ left: arrow.right, top: arrow.y }} />
      <AnimatedBeam
        containerRef={containerRef}
        fromRef={fromRef}
        toRef={toRef}
        reverse={arrow.reverse}
        delay={arrow.delay}
        duration={4}
        pathWidth={2.5}
        pathOpacity={0}
        gradientStartColor="var(--color-brand-accent)"
        gradientStopColor="var(--color-brand-accent)"
      />
    </>
  );
}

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
  const containerRef = useRef<HTMLDivElement>(null);
  const reduceMotion = useReducedMotion();

  return (
    <div ref={containerRef} className={cn("relative h-[224px] w-[480px]", className)}>
      <svg
        viewBox="0 0 480 224"
        className="absolute inset-0 size-full"
        fill="none"
        stroke="var(--kdb-accent)"
        strokeWidth={1.5}
        strokeLinecap="round"
        strokeLinejoin="round"
        aria-hidden
      >
        {ARROWS.map((arrow) => (
          <path key={`${arrow.left}-${arrow.y}`} d={arrowPath(arrow)} />
        ))}
      </svg>
      {!reduceMotion &&
        ARROWS.map((arrow) => (
          <ArrowBeam key={`${arrow.left}-${arrow.y}`} arrow={arrow} containerRef={containerRef} />
        ))}
      <img
        src={stackUrl}
        alt="KalamDB serves SQL tables, live queries and durable topics from one engine"
        width={566}
        height={556}
        className="absolute left-[99px] top-2 h-[208px] w-auto max-w-none"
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
