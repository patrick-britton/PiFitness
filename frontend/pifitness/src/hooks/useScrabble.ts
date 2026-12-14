'use client';

import { useCallback, useMemo, useState } from 'react';
import { useMutation } from '@tanstack/react-query';
import { API } from '../lib/api-client';
import type {
  ScrabblePlay,
  ScrabbleResolveRequest,
  ScrabbleSolveResponse,
} from '../lib/types/scrabble';

export interface SolveScreenshotVariables {
  file: File;
  maxResults?: number;
}

/**
 * Stable identifier for a candidate play on the board.
 */
export function getScrabblePlayKey(play: ScrabblePlay): string {
  return `${play.word}:${play.direction}:${play.start_r}:${play.start_c}`;
}

/**
 * Return play keys from `current` whose word was not present in `baseline`.
 */
export function getNewlyEnabledPlayKeys(
  baseline: ScrabblePlay[],
  current: ScrabblePlay[]
): Set<string> {
  if (baseline.length === 0) {
    return new Set();
  }
  const baselineWords = new Set(baseline.map((p) => p.word.toUpperCase()));
  const newlyEnabled = new Set<string>();
  for (const play of current) {
    if (!baselineWords.has(play.word.toUpperCase())) {
      newlyEnabled.add(getScrabblePlayKey(play));
    }
  }
  return newlyEnabled;
}

/**
 * Upload a Scrabble Shakeup screenshot and solve the parsed board.
 */
export function useSolveScreenshot() {
  return useMutation<ScrabbleSolveResponse, Error, SolveScreenshotVariables>({
    mutationFn: ({ file, maxResults }) => API.scrabble.solveImage(file, maxResults),
  });
}

/**
 * Re-solve an edited board/rack/key-tile payload without re-uploading an image.
 */
export function useResolveBoard() {
  return useMutation<ScrabbleSolveResponse, Error, ScrabbleResolveRequest>({
    mutationFn: (payload) => API.scrabble.resolve(payload),
  });
}

/**
 * Track the initial screenshot's plays as a baseline so subsequent re-solves
 * can highlight newly enabled words after letter or key-tile corrections.
 */
export function useScrabbleBaseline(currentPlays: ScrabblePlay[]) {
  const [baselinePlays, setBaselinePlays] = useState<ScrabblePlay[]>([]);

  const captureBaseline = useCallback((plays: ScrabblePlay[]) => {
    setBaselinePlays(plays);
  }, []);

  const clearBaseline = useCallback(() => {
    setBaselinePlays([]);
  }, []);

  const newlyEnabledKeys = useMemo(
    () => getNewlyEnabledPlayKeys(baselinePlays, currentPlays),
    [baselinePlays, currentPlays]
  );

  return {
    baselinePlays,
    newlyEnabledKeys,
    captureBaseline,
    clearBaseline,
  };
}
