import type { DependencyList } from "react";
import { useCallback, useEffect, useRef, useState } from "react";
import { toErrorMessage } from "./errors";

export interface UseAsyncOptions {
  /**
   * When `false`, the fetcher never runs: `data` sits at `initial`, `loading`
   * is `false`, and `error` is `null` — the `if (!db) return` guard the pages
   * hand-rolled before a required id/filter was chosen, generalized. Flipping
   * back to `true` (e.g. once a database is selected) triggers a normal load.
   * Defaults to `true`.
   */
  enabled?: boolean;
  /**
   * Reset `data` to `initial` whenever `deps` (or `enabled`) change, before the
   * new load starts — so a database/filter switch never shows the previous
   * list while the next one loads. Defaults to `false`.
   */
  resetOnChange?: boolean;
  /**
   * Called synchronously when `deps` (or `enabled`) change, before the load
   * starts, for page-local state that must reset alongside the data (action
   * errors, confirm prompts, expanded rows). Read through a ref, so it need
   * not be memoized.
   */
  onChange?: () => void;
}

export interface UseAsyncResult<T> {
  data: T;
  loading: boolean;
  error: string | null;
  /** Re-run the fetcher. Also fires on mount and whenever `deps` change. */
  refresh: () => Promise<void>;
  /** Imperative data setter (e.g. for optimistic updates before a refresh). */
  setData: (next: T | ((prev: T) => T)) => void;
}

/**
 * Load-on-mount async data with loading/error state and a manual `refresh`.
 *
 * `fetcher` is recalled whenever `deps` change. On error, `data` resets to the
 * `initial` value passed (matching the `setX([])` convention the pages used
 * inline) and `error` holds the {@link toErrorMessage} string. Pages that need
 * richer reset behavior, or whose fetch populates several state slots at once,
 * should keep the manual `try/catch` + `toErrorMessage` pattern instead.
 *
 * Pass `{ enabled: false }` (see {@link UseAsyncOptions}) while a required
 * dependency — a selected database, an id — isn't available yet; the fetcher
 * is skipped and `data`/`loading`/`error` sit at their empty state instead of
 * firing a doomed request.
 *
 * Like `useEffect`, list every closed-over value in `deps` or the refresh goes
 * stale; `fetcher` itself is read through a ref so it does not need to be
 * memoized by the caller.
 */
export function useAsync<T>(
  fetcher: () => Promise<T>,
  deps: DependencyList,
  initial: T,
  options?: UseAsyncOptions,
): UseAsyncResult<T> {
  const enabled = options?.enabled ?? true;
  const [data, setData] = useState<T>(initial);
  const [loading, setLoading] = useState(enabled);
  const [error, setError] = useState<string | null>(null);
  // Latest fetcher + initial-value live in refs so the stable `refresh` callback
  // never goes stale without forcing a re-run (and re-fetch) on every render.
  const fetcherRef = useRef(fetcher);
  fetcherRef.current = fetcher;
  const initialRef = useRef(initial);
  initialRef.current = initial;
  const enabledRef = useRef(enabled);
  enabledRef.current = enabled;
  const resetOnChange = options?.resetOnChange ?? false;
  const onChangeRef = useRef(options?.onChange);
  onChangeRef.current = options?.onChange;

  // Loads overlap and answer in any order. An answer applies if its deps are
  // still current and it is newer than the last applied one; requiring the
  // newest call would show nothing on a server slower than a page's timer.
  const generation = useRef(0);
  const issued = useRef(0);
  const applied = useRef(0);

  const refresh = useCallback(async () => {
    if (!enabledRef.current) return;
    const born = generation.current;
    const call = ++issued.current;
    const supersedes = () => born === generation.current && call > applied.current;
    setLoading(true);
    setError(null);
    try {
      const next = await fetcherRef.current();
      if (!supersedes()) return;
      applied.current = call;
      setData(next);
      setError(null);
      setLoading(false);
    } catch (e) {
      if (!supersedes()) return;
      applied.current = call;
      setError(toErrorMessage(e));
      setData(initialRef.current);
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    if (resetOnChange) setData(initialRef.current);
    onChangeRef.current?.();
    if (!enabled) {
      setData(initialRef.current);
      setLoading(false);
      setError(null);
    } else {
      void refresh();
    }
    return () => {
      generation.current++;
    };
    // `deps` (plus `enabled`) is the caller-controlled trigger list (see hook
    // docstring); `refresh` is stable (empty-dep useCallback) so listing it
    // does not change when this effect re-runs.
  }, [enabled, resetOnChange, ...deps, refresh]);

  return { data, loading, error, refresh, setData };
}
