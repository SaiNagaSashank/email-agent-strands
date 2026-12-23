import {
  useEffect,
  useRef,
  useState,
  type CSSProperties,
  type PointerEvent,
} from "react";
import {
  BrainCircuit,
  ChevronRight,
  ChevronLeft,
  Focus,
  Minus,
  Plus,
  Users,
  Tag,
  Folder,
  Mail,
  Calendar,
  BookOpen,
  Wallet,
  FileText,
  PenTool,
  Code,
} from "lucide-react";

export type NodeCard = { title: string; preview: string; count?: number };
const colors = [
  "#7361ed",
  "#0fafa0",
  "#e58a25",
  "#e45a89",
  "#4386ee",
  "#a65ce0",
];
function icon(title: string) {
  for (const [pattern, Icon] of [
    [/design|brand|creative/i, PenTool],
    [/team|people|contact/i, Users],
    [/budget|finance|invoice/i, Wallet],
    [/event|schedule|meeting/i, Calendar],
    [/project|work/i, Folder],
    [/email|@/i, Mail],
    [/engineer|develop|code/i, Code],
    [/research|note/i, BookOpen],
  ] as const)
    if (pattern.test(title)) return Icon;
  return Tag;
}
type Point = { x: number; y: number };
const origin = { x: 0, y: 0 };
function position(i: number, n: number): Point {
  const angle =
    (2 * Math.PI * i) / n + (n % 2 ? -Math.PI / 2 : n === 6 ? Math.PI / 6 : 0);
  return { x: Math.cos(angle) * 395, y: Math.sin(angle) * 229 };
}
function Hub() {
  return (
    <div className="nucleus">
      <svg viewBox="-98 -98 196 196" aria-hidden="true">
        <defs>
          <linearGradient id="strand">
            <stop stopColor="#40d8ff" />
            <stop offset=".5" stopColor="#8262ff" />
            <stop offset="1" stopColor="#ed85fc" />
          </linearGradient>
        </defs>
        {[0, 60, 120].map((a) => (
          <g key={a} transform={"rotate(" + a + ")"}>
            <ellipse
              rx="91"
              ry="46"
              fill="none"
              stroke="url(#strand)"
              strokeWidth="1.4"
            />
            <circle cx="91" cy="0" r="4" fill="#9380fc" />
          </g>
        ))}
      </svg>
      <BrainCircuit />
    </div>
  );
}
export function MemoryCanvas({
  nodes,
  title,
  count,
  select,
  collapse,
  sender,
}: {
  sender: boolean;
  nodes: NodeCard[];
  title: string;
  count: number;
  select: (i: number) => void;
  collapse?: () => void;
}) {
  const host = useRef<HTMLDivElement>(null);
  const [fit, size] = useState(1),
    [zoom, scale] = useState(1),
    [pan, move] = useState(origin),
    [positions, place] = useState<Record<number, Point>>({}),
    [page, setPage] = useState(0),
    [folded, fold] = useState(false);
  const shown = folded ? [] : nodes.slice(page * 6, page * 6 + 6);
  const point = (id: number) =>
    positions[id] ?? (id === -1 ? origin : position(id, shown.length));
  const center = point(-1);
  const z = fit * zoom;
  const drag = useRef<{
    pointer: number;
    id?: number;
    start: Point;
    base: Point;
    moved: boolean;
  } | null>(null);
  const suppress = useRef(false);
  const reset = () => {
    scale(1);
    move(origin);
    place({});
  };
  const change = (factor: number) =>
    scale((v) => Math.min(3, Math.max(0.5, v * factor)));
  useEffect(() => {
    const el = host.current!;
    const observer = new ResizeObserver(() =>
      size(
        Math.min(
          1.24,
          Math.max(0.34, (el.clientWidth - 32) / 1040),
          Math.max(0.5, (el.clientHeight - 104) / 634),
        ),
      ),
    );
    observer.observe(el);
    const wheel = (e: WheelEvent) => {
      e.preventDefault();
      change(Math.exp(-e.deltaY * 0.001));
    };
    el.addEventListener("wheel", wheel, { passive: false });
    return () => {
      observer.disconnect();
      el.removeEventListener("wheel", wheel);
    };
  }, []);
  function begin(e: PointerEvent<HTMLElement>, id?: number) {
    if (e.button !== 0 || drag.current) return;
    e.stopPropagation();
    e.currentTarget.setPointerCapture(e.pointerId);
    suppress.current = false;
    drag.current = {
      pointer: e.pointerId,
      id,
      start: { x: e.clientX, y: e.clientY },
      base: id === undefined ? pan : point(id),
      moved: false,
    };
  }
  function update(e: PointerEvent) {
    const d = drag.current;
    if (!d || d.pointer !== e.pointerId) return;
    const x = e.clientX - d.start.x,
      y = e.clientY - d.start.y;
    if (!d.moved && Math.hypot(x, y) < 5) return;
    d.moved = true;
    suppress.current = true;
    if (d.id === undefined) move({ x: d.base.x + x, y: d.base.y + y });
    else
      place({
        ...positions,
        [d.id]: { x: d.base.x + x / z, y: d.base.y + y / z },
      });
  }
  function at(id: number) {
    const p = point(id);
    return { left: p.x, top: p.y, "--hue": colors[id] } as CSSProperties;
  }
  return (
    <div
      className="chart"
      ref={host}
      aria-label="Interactive memory map"
      tabIndex={0}
      onPointerDown={(e) => begin(e)}
      onPointerMove={update}
      onLostPointerCapture={() => {
        drag.current = null;
      }}
      onKeyDown={(e) => {
        const delta: Record<string, Point> = {
          ArrowUp: { x: 0, y: 36 },
          ArrowDown: { x: 0, y: -36 },
          ArrowLeft: { x: 36, y: 0 },
          ArrowRight: { x: -36, y: 0 },
        };
        if (delta[e.key]) {
          e.preventDefault();
          const { x, y } = delta[e.key];
          move({ x: pan.x + x, y: pan.y + y });
        }
        if (e.key === "+") change(1.2);
        if (e.key === "-") change(1 / 1.2);
        if (e.key === "0") reset();
      }}
    >
      <div
        className="world"
        style={{
          transform:
            "translate(" + pan.x + "px," + pan.y + "px) scale(" + z + ")",
        }}
      >
        <svg className="wires" aria-hidden="true">
          {shown.map((_, i) => {
            const { x, y } = point(i),
              middle = (x + center.x) / 2;
            const path =
              "M " +
              center.x +
              " " +
              center.y +
              " C " +
              middle +
              " " +
              center.y +
              " " +
              middle +
              " " +
              y +
              " " +
              x +
              " " +
              y;
            return (
              <g key={i} stroke={colors[i]} fill="none">
                <path d={path} strokeWidth="7" opacity=".09" />
                <path d={path} strokeWidth="2" />
                <circle
                  cx={middle}
                  cy={(y + center.y) / 2}
                  r="5"
                  fill={colors[i]}
                  strokeWidth="8"
                  strokeOpacity=".18"
                />
              </g>
            );
          })}
        </svg>
        <button
          className="hub"
          style={at(-1)}
          onPointerDown={(e) => begin(e, -1)}
          title={
            collapse
              ? "Back to overview"
              : folded
                ? "Show groups"
                : "Collapse groups"
          }
          aria-expanded={!folded}
          onClick={(e) => {
            if (e.detail && suppress.current) return;
            if (collapse) collapse();
            else fold(!folded);
          }}
        >
          <Hub />
          <b>{title}</b>
          <small>
            {count} {count === 1 ? "memory" : "memories"}
          </small>
        </button>
        {shown.map((node, i) => {
          const Icon = node.count
            ? sender
              ? Users
              : icon(node.title)
            : FileText;
          return (
            <button
              className="node"
              key={page * 6 + i}
              style={at(i)}
              onPointerDown={(e) => begin(e, i)}
              onClick={(e) => {
                if (!e.detail || !suppress.current) select(page * 6 + i);
              }}
            >
              <span className="row">
                <span className="symbol">
                  <Icon />
                </span>
                <b title={node.title}>{node.title}</b>
                <ChevronRight />
              </span>
              {node.count !== undefined && (
                <span className="row distribution">
                  <strong>{node.count}</strong>
                  {+((100 * node.count) / count).toFixed(1)}% of loaded memories
                </span>
              )}
              <span className="excerpt">{node.preview}</span>
            </button>
          );
        })}
      </div>
      <div className="mapbar" onPointerDown={(e) => e.stopPropagation()}>
        <button title="Zoom out" onClick={() => change(1 / 1.2)}>
          <Minus />
        </button>
        <small>{Math.round(z * 100)}%</small>
        <button title="Zoom in" onClick={() => change(1.2)}>
          <Plus />
        </button>
        <button title="Fit and reset layout" onClick={reset}>
          <Focus />
        </button>
        {nodes.length > 6 && !folded && (
          <>
            <button
              title="Previous nodes"
              disabled={!page}
              onClick={() => {
                reset();
                setPage(page - 1);
              }}
            >
              <ChevronLeft />
            </button>
            {page + 1}/{Math.ceil(nodes.length / 6)}
            <button
              title="Next nodes"
              disabled={(page + 1) * 6 >= nodes.length}
              onClick={() => {
                reset();
                setPage(page + 1);
              }}
            >
              <ChevronRight />
            </button>
          </>
        )}
      </div>
    </div>
  );
}
