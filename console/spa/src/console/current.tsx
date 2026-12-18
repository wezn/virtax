import type { Event } from "@/api/types/control";
import { failed, type Failure } from "@/kit/failure";
import { Moment } from "@/ui/moment";
import type { Loading } from "@/ui/loading";
import { useCallback, useEffect, useRef, useState } from "react";
import { whenAnswered } from "@/ui/action";
import { matches, type About } from "./about";
import { api } from "./console";

export type { About } from "./about";

export const askAgainEvery = 10;


type Heard = (event: Event) => void;

const hearing = new Set<Heard>();
const kept: Event[] = [];
let following = false;
let last: Event["at"] | undefined;
const reconnects = new Set<() => void>();


export function follow(): void {
  if (following) return;
  following = true;
  const open = () => {
    api.cluster.events(last === undefined ? { follow: true } : { after: last, follow: true }).open({
      item: (event) => {
        if (failed(event)) return;
        last = event.at;
        kept.push(event);
        if (kept.length > 5000) kept.shift();
        for (const heard of hearing) heard(event);
      },
      end: () => {
        setTimeout(() => {
          open();
          for (const then of reconnects) then();
        }, 2000);
      },
    });
  };
  open();
}

export function happened(): readonly Event[] {
  return kept;
}

export function hear(heard: Heard): () => void {
  hearing.add(heard);
  return () => {
    hearing.delete(heard);
  };
}

export function whenReconnected(then: () => void): () => void {
  reconnects.add(then);
  return () => {
    reconnects.delete(then);
  };
}

export function useHeard(heard: Heard): void {
  const latest = useRef(heard);
  latest.current = heard;
  useEffect(() => {
    return hear((event) => latest.current(event));
  }, []);
}

const nudges = new Set<() => void>();

export function nudge(): void {
  for (const one of nudges) one();
}

function plain(value: unknown): value is Record<string, unknown> {
  if (typeof value !== "object" || value === null) return false;
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

function keyed(items: readonly unknown[]): Map<string, unknown> | undefined {
  const byId = new Map<string, unknown>();
  for (const item of items) {
    if (!plain(item) || typeof item.id !== "string" || byId.has(item.id)) return undefined;
    byId.set(item.id, item);
  }
  return byId;
}

export function shared<T>(before: unknown, after: T): T {
  if (Object.is(before, after)) return after;
  if (Array.isArray(before) && Array.isArray(after)) {
    const byId = before.length > 0 && after.length > 0 ? keyed(before) : undefined;
    let same = before.length === after.length;
    const out = after.map((item: unknown, at) => {
      const earlier = byId !== undefined && plain(item) && typeof item.id === "string" ? byId.get(item.id) : before[at];
      const kept = shared(earlier, item);
      if (kept !== before[at]) same = false;
      return kept;
    });
    return (same ? before : out) as T;
  }
  if (plain(before) && plain(after)) {
    const keys = Object.keys(after);
    let same = keys.length === Object.keys(before).length;
    const out: Record<string, unknown> = {};
    for (const key of keys) {
      const kept = shared(before[key], after[key]);
      if (!Object.prototype.hasOwnProperty.call(before, key) || kept !== before[key]) same = false;
      out[key] = kept;
    }
    return (same ? before : out) as T;
  }
  return after;
}

export type Kept<T> = Loading<T> & { again: () => void; refresh: () => void; behind?: Date; lately?: Failure };

export function useKept<Answer>(ask: () => Promise<Answer>, about: readonly About[], keys: readonly unknown[]): Kept<Exclude<Answer, Failure>> {
  type Value = Exclude<Answer, Failure>;
  const [state, setState] = useState<{ loading: Loading<Value>; behind?: Date; last?: Date; lately?: Failure }>({ loading: { state: "waiting" } });
  const asking = useRef(0);
  const askRef = useRef(ask);
  askRef.current = ask;
  const aboutRef = useRef(about);
  aboutRef.current = about;

  const run = useCallback((fresh: boolean) => {
    const number = ++asking.current;
    if (fresh) setState({ loading: { state: "waiting" } });
    else setState((now) => (now.loading.state === "ready" ? { ...now, loading: { ...now.loading, again: true } } : now));
    askRef.current().then(
      (answer) => {
        if (number !== asking.current) return;
        if (failed(answer)) {
          setState((now) =>
            now.loading.state === "ready" && !fresh
              ? { ...now, loading: { ...now.loading, again: false }, behind: now.last ?? new Date(), lately: answer as Failure }
              : { loading: { state: "failed", failure: answer as Failure } },
          );
        } else {
          setState((now) => ({ loading: { state: "ready", value: shared(now.loading.state === "ready" ? now.loading.value : undefined, answer as Value), again: false }, last: new Date() }));
        }
      },
      (error: unknown) => {
        if (number !== asking.current) return;
        setState({ loading: { state: "failed", failure: { failure: "unavailable", reason: String(error) } } });
      },
    );
  }, []);

  useEffect(() => {
    run(true);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, keys);

  const pending = useRef<number | undefined>(undefined);
  const lastAsked = useRef(0);
  const soon = useCallback(() => {
    if (pending.current !== undefined) return;
    const wait = Math.max(0, 1000 - (Date.now() - lastAsked.current));
    pending.current = window.setTimeout(() => {
      pending.current = undefined;
      lastAsked.current = Date.now();
      run(false);
    }, wait);
  }, [run]);

  useHeard((event) => {
    if (matches(event, aboutRef.current)) soon();
  });

  useEffect(
    () =>
      whenAnswered(() => {
        window.clearTimeout(pending.current);
        pending.current = undefined;
        lastAsked.current = Date.now();
        run(false);
      }),
    [run],
  );

  useEffect(() => {
    nudges.add(soon);
    return () => {
      nudges.delete(soon);
    };
  }, [soon]);

  const timed = about.length === 0;
  useEffect(() => {
    if (!timed) return;
    const timer = window.setInterval(() => {
      if (document.visibilityState === "visible") run(false);
    }, askAgainEvery * 1000);
    return () => window.clearInterval(timer);
  }, [timed, run]);

  useEffect(() => () => window.clearTimeout(pending.current), []);

  const again = useCallback(() => run(true), [run]);
  const refresh = useCallback(() => run(false), [run]);
  return { ...state.loading, again, refresh, behind: state.behind, lately: state.lately } as Kept<Value>;
}

export function settled<T>(wait: () => Promise<T | Failure>): void {
  void wait().then(() => nudge());
}

export function Behind({ since }: { since?: Date }) {
  if (!since) return null;
  return (
    <div className="mb-s text-small text-faint">
      Could not refresh. Showing data from <Moment at={since} form="clock" />
    </div>
  );
}
