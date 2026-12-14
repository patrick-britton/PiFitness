/**
 * Scrabble Shakeup solver types matching backend/pifitness/scrabble/schemas.py
 */

export interface ScrabbleTile {
  letter: string | null;
  value: number | null;
  is_blank: boolean;
  ink: string;
  value_boosted: boolean;
  round_only: boolean;
  key_tile: boolean;
  needs_review: boolean;
  reasons: string[];
  alts: string[];
  letter_score: number;
}

export interface ScrabbleBoardCell {
  r: number;
  c: number;
  state: string;
  tile: ScrabbleTile | null;
  premium: string | null;
  reason: string | null;
}

export interface ScrabbleRule {
  id: string;
  title: string;
  text: string;
  params: Record<string, unknown>;
  note: string;
  affects_play: boolean;
  affects_score: boolean;
}

export interface ScrabbleResolveRequest {
  window: Record<string, unknown>;
  cells: ScrabbleBoardCell[];
  rack: ScrabbleTile[];
  extra_tile: ScrabbleTile | null;
  key_tile: [number, number] | null;
  rules: ScrabbleRule[];
  ui: Record<string, unknown>;
  warnings: string[];
  max_results?: number;
}

export interface ScrabblePlacedTile {
  r: number;
  c: number;
  letter: string;
  value: number;
  is_blank: boolean;
  from_extra: boolean;
}

export interface ScrabbleWordScoreDetail {
  word: string;
  score: number;
  direction: "across" | "down";
  r: number;
  c: number;
  middle_bonus: number;
}

export interface ScrabblePlay {
  rank: number;
  word: string;
  direction: "across" | "down";
  start_r: number;
  start_c: number;
  score: number;
  tiles_used: number;
  uses_key_tile: boolean;
  bingo_bonus: number;
  placements: ScrabblePlacedTile[];
  words_formed: ScrabbleWordScoreDetail[];
}

export interface ScrabbleSolveResponse {
  plays: ScrabblePlay[];
  key_tile_required: boolean;
  key_tile_missing: boolean;
  board_rows: number;
  board_cols: number;
  padding: number;
  warnings: string[];
  parsed_board: ScrabbleResolveRequest | null;
}
