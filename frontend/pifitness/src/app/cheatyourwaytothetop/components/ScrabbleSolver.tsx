'use client';

import React, { useMemo, useRef, useState } from 'react';
import {
  getScrabblePlayKey,
  useResolveBoard,
  useScrabbleBaseline,
  useSolveScreenshot,
} from '../../../hooks/useScrabble';
import type {
  ScrabbleBoardCell,
  ScrabblePlay,
  ScrabbleResolveRequest,
  ScrabbleSolveResponse,
  ScrabbleTile,
} from '../../../lib/types/scrabble';

const ALPHABET = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ'.split('');

const PREMIUM_STYLES: Record<string, string> = {
  TW: 'bg-rose-900/70 text-rose-200 border-rose-500/50',
  DW: 'bg-pink-900/60 text-pink-200 border-pink-500/40',
  TL: 'bg-sky-900/70 text-sky-200 border-sky-500/50',
  DL: 'bg-teal-900/60 text-teal-200 border-teal-500/40',
  STAR: 'bg-amber-900/60 text-amber-200 border-amber-500/50',
};

type EditTarget =
  | { kind: 'cell'; r: number; c: number }
  | { kind: 'rack'; index: number }
  | { kind: 'extra' };

function makeTile(letter: string, existing?: ScrabbleTile | null): ScrabbleTile {
  const clean = letter.toUpperCase();
  return {
    letter: clean,
    value: existing?.value ?? null,
    is_blank: existing?.is_blank ?? false,
    ink: existing?.ink ?? 'black',
    value_boosted: existing?.value_boosted ?? false,
    round_only: existing?.round_only ?? false,
    key_tile: existing?.key_tile ?? false,
    needs_review: false,
    reasons: [],
    alts: existing?.alts ?? [],
    letter_score: existing?.letter_score ?? 0,
  };
}

function getPremiumLabel(premium: string | null | undefined): string {
  if (!premium) return '';
  if (premium === 'STAR' || premium === 'CENTER') return '★';
  return premium;
}

function getPlayRowKey(play: ScrabblePlay, idx: number): string {
  return `${getScrabblePlayKey(play)}:${play.rank}:${idx}`;
}

export default function ScrabbleSolver() {
  const fileInputRef = useRef<HTMLInputElement | null>(null);

  const solveMutation = useSolveScreenshot();
  const resolveMutation = useResolveBoard();

  const [response, setResponse] = useState<ScrabbleSolveResponse | null>(null);
  const [board, setBoard] = useState<ScrabbleResolveRequest | null>(null);
  const [selectedPlayKey, setSelectedPlayKey] = useState<string | null>(null);
  const [editTarget, setEditTarget] = useState<EditTarget | null>(null);
  const [pickKeyMode, setPickKeyMode] = useState(false);
  const [rulesExpanded, setRulesExpanded] = useState(false);

  const plays = response?.plays ?? [];
  const { newlyEnabledKeys, captureBaseline, clearBaseline } = useScrabbleBaseline(plays);

  const isBusy = solveMutation.isPending || resolveMutation.isPending;
  const activeError = solveMutation.error?.message || resolveMutation.error?.message || null;

  const selectedPlay = useMemo(
    () => plays.find((p, idx) => getPlayRowKey(p, idx) === selectedPlayKey) ?? null,
    [plays, selectedPlayKey]
  );

  const placementMap = useMemo(() => {
    const map = new Map<string, ScrabblePlay['placements'][number]>();
    if (!selectedPlay) return map;
    for (const pl of selectedPlay.placements) {
      map.set(`${pl.r}:${pl.c}`, pl);
    }
    return map;
  }, [selectedPlay]);

  const cellMap = useMemo(() => {
    const map = new Map<string, ScrabbleBoardCell>();
    if (!board) return map;
    for (const cell of board.cells) {
      map.set(`${cell.r}:${cell.c}`, cell);
    }
    return map;
  }, [board]);

  const gridBounds = useMemo(() => {
    if (!board || board.cells.length === 0) {
      return { rows: 0, cols: 0 };
    }
    let maxR = 0;
    let maxC = 0;
    for (const cell of board.cells) {
      if (cell.r > maxR) maxR = cell.r;
      if (cell.c > maxC) maxC = cell.c;
    }
    return {
      rows: Math.max(response?.board_rows ?? 0, maxR + 1),
      cols: Math.max(response?.board_cols ?? 0, maxC + 1),
    };
  }, [board, response]);

  function handleUploadClick() {
    fileInputRef.current?.click();
  }

  function handleFileChange(e: React.ChangeEvent<HTMLInputElement>) {
    const file = e.target.files?.[0];
    if (!file) return;
    e.target.value = '';
    setEditTarget(null);
    setSelectedPlayKey(null);
    setPickKeyMode(false);
    clearBaseline();

    solveMutation.mutate(
      { file, maxResults: 25 },
      {
        onSuccess: (data) => {
          setResponse(data);
          setBoard(data.parsed_board);
          captureBaseline(data.plays);
          if (data.plays.length > 0) {
            setSelectedPlayKey(getPlayRowKey(data.plays[0], 0));
          }
          if (data.key_tile_required && data.key_tile_missing) {
            setPickKeyMode(true);
          }
        },
      }
    );
  }

  function applyAndResolve(nextBoard: ScrabbleResolveRequest) {
    setBoard(nextBoard);
    setEditTarget(null);
    setPickKeyMode(false);
    resolveMutation.mutate(nextBoard, {
      onSuccess: (data) => {
        setResponse(data);
        setBoard(data.parsed_board);
        if (data.plays.length > 0) {
          setSelectedPlayKey(getPlayRowKey(data.plays[0], 0));
        } else {
          setSelectedPlayKey(null);
        }
      },
    });
  }

  function handleSelectKeyCell(r: number, c: number) {
    if (!board) return;
    const nextCells = board.cells.map((cell) =>
      cell.tile
        ? {
            ...cell,
            tile: {
              ...cell.tile,
              key_tile: cell.r === r && cell.c === c,
            },
          }
        : cell
    );
    const nextBoard: ScrabbleResolveRequest = {
      ...board,
      cells: nextCells,
      key_tile: [r, c],
    };
    applyAndResolve(nextBoard);
  }

  function handleUpdateTargetLetter(letter: string | null) {
    if (!board || !editTarget) return;

    if (editTarget.kind === 'rack') {
      const nextRack = [...board.rack];
      const existing = nextRack[editTarget.index];
      if (!letter) {
        nextRack.splice(editTarget.index, 1);
      } else {
        nextRack[editTarget.index] = makeTile(letter, existing);
      }
      applyAndResolve({ ...board, rack: nextRack });
      return;
    }

    if (editTarget.kind === 'extra') {
      const nextExtra = letter ? makeTile(letter, board.extra_tile) : null;
      applyAndResolve({ ...board, extra_tile: nextExtra });
      return;
    }

    // cell edit
    const { r, c } = editTarget;
    const idx = board.cells.findIndex((cell) => cell.r === r && cell.c === c);
    const nextCells = [...board.cells];
    if (idx >= 0) {
      const existing = nextCells[idx];
      nextCells[idx] = {
        ...existing,
        state: letter ? 'tile' : 'empty',
        tile: letter ? makeTile(letter, existing.tile) : null,
      };
    } else if (letter) {
      nextCells.push({
        r,
        c,
        state: 'tile',
        tile: makeTile(letter),
        premium: null,
        reason: null,
      });
    }
    applyAndResolve({ ...board, cells: nextCells });
  }

  function handleToggleTargetBlank() {
    if (!board || !editTarget) return;
    if (editTarget.kind === 'rack') {
      const nextRack = [...board.rack];
      const existing = nextRack[editTarget.index];
      if (!existing) return;
      nextRack[editTarget.index] = { ...existing, is_blank: !existing.is_blank };
      applyAndResolve({ ...board, rack: nextRack });
    } else if (editTarget.kind === 'extra' && board.extra_tile) {
      applyAndResolve({
        ...board,
        extra_tile: { ...board.extra_tile, is_blank: !board.extra_tile.is_blank },
      });
    } else if (editTarget.kind === 'cell') {
      const nextCells = board.cells.map((cell) =>
        cell.r === editTarget.r && cell.c === editTarget.c && cell.tile
          ? { ...cell, tile: { ...cell.tile, is_blank: !cell.tile.is_blank } }
          : cell
      );
      applyAndResolve({ ...board, cells: nextCells });
    }
  }

  function getEditingTile(): ScrabbleTile | null {
    if (!board || !editTarget) return null;
    if (editTarget.kind === 'extra') return board.extra_tile ?? null;
    if (editTarget.kind === 'rack') return board.rack[editTarget.index] ?? null;
    return cellMap.get(`${editTarget.r}:${editTarget.c}`)?.tile ?? null;
  }

  const editingTile = getEditingTile();
  const keyTileMissing = Boolean(response?.key_tile_required && response?.key_tile_missing);
  const keyTileCell = board?.key_tile
    ? cellMap.get(`${board.key_tile[0]}:${board.key_tile[1]}`) ?? null
    : null;

  return (
    <div className="min-h-screen bg-zinc-950 text-zinc-100 pb-10">
      <div className="mx-auto w-full max-w-md px-3 pt-4 space-y-3">
        {/* Header + single-tap upload */}
        <header className="flex items-center justify-between gap-2">
          <div>
            <h1 className="text-lg font-bold tracking-tight text-white">
              Scrabble Shakeup Solver
            </h1>
            <p className="text-xs text-zinc-400">
              Upload screenshot · Tap any tile to fix OCR
            </p>
          </div>
          <button
            type="button"
            onClick={handleUploadClick}
            disabled={isBusy}
            className="inline-flex min-h-[44px] items-center gap-2 rounded-xl bg-emerald-500 px-3.5 py-2 text-sm font-semibold text-zinc-950 shadow-sm active:scale-[0.98] disabled:opacity-60"
          >
            {solveMutation.isPending ? (
              <span className="h-4 w-4 animate-spin rounded-full border-2 border-zinc-950 border-t-transparent" />
            ) : (
              <svg className="h-4 w-4" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2">
                <path d="M23 19a2 2 0 0 1-2 2H3a2 2 0 0 1-2-2V8a2 2 0 0 1 2-2h4l2-3h6l2 3h4a2 2 0 0 1 2 2z" />
                <circle cx="12" cy="13" r="4" />
              </svg>
            )}
            <span>{response ? 'New Shot' : 'Upload'}</span>
          </button>
          <input
            ref={fileInputRef}
            type="file"
            accept="image/*"
            onChange={handleFileChange}
            className="hidden"
          />
        </header>

        {/* Empty state */}
        {!response && !solveMutation.isPending && (
          <button
            type="button"
            onClick={handleUploadClick}
            className="flex w-full flex-col items-center justify-center gap-3 rounded-2xl border-2 border-dashed border-zinc-700 bg-zinc-900/60 px-6 py-12 text-center active:bg-zinc-900"
          >
            <div className="flex h-12 w-12 items-center justify-center rounded-full bg-emerald-500/15 text-emerald-400">
              <svg className="h-6 w-6" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2">
                <path d="M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4" />
                <polyline points="17 8 12 3 7 8" />
                <line x1="12" y1="3" x2="12" y2="15" />
              </svg>
            </div>
            <div className="space-y-1">
              <p className="text-sm font-semibold text-white">
                Tap to upload a Scrabble Shakeup screenshot
              </p>
              <p className="text-xs text-zinc-400">
                Parses board, rack, key tile, and round rules automatically
              </p>
            </div>
          </button>
        )}

        {/* Loading state */}
        {solveMutation.isPending && (
          <div className="flex items-center justify-center gap-2 rounded-xl border border-zinc-800 bg-zinc-900/80 py-8 text-sm text-zinc-300">
            <span className="h-5 w-5 animate-spin rounded-full border-2 border-emerald-400 border-t-transparent" />
            <span>Reading screenshot and finding best plays…</span>
          </div>
        )}

        {/* Error banner */}
        {activeError && (
          <div className="flex items-start gap-2 rounded-xl border border-rose-500/40 bg-rose-950/50 p-3 text-xs text-rose-200">
            <span className="shrink-0 font-bold text-rose-400">⚠</span>
            <span>{activeError}</span>
          </div>
        )}

        {/* Warnings */}
        {response && response.warnings.length > 0 && (
          <div className="space-y-1 rounded-xl border border-amber-500/30 bg-amber-950/30 p-2.5 text-xs text-amber-200">
            {response.warnings.map((w, idx) => (
              <div key={idx} className="flex items-start gap-1.5">
                <span className="shrink-0 font-bold text-amber-400">⚠</span>
                <span>{w}</span>
              </div>
            ))}
          </div>
        )}

        {/* Missing Key Tile Prompt */}
        {board && (keyTileMissing || pickKeyMode) && (
          <div className="rounded-xl border border-amber-400/60 bg-amber-950/50 p-3">
            <div className="flex items-center justify-between gap-2">
              <div className="flex items-center gap-2 text-xs font-semibold text-amber-200">
                <span className="text-amber-400">🔑</span>
                <span>
                  {keyTileMissing
                    ? 'Key tile not identified — tap the Key Tile on the board below to solve'
                    : 'Tap any tile on the board below to set it as the Key Tile'}
                </span>
              </div>
              {!keyTileMissing && (
                <button
                  type="button"
                  onClick={() => setPickKeyMode(false)}
                  className="rounded px-1.5 py-0.5 text-xs font-bold text-amber-300 hover:bg-amber-900/50"
                  aria-label="Cancel key tile selection"
                >
                  ✕
                </button>
              )}
            </div>
          </div>
        )}

        {/* Parsed Board + Rack + Rules */}
        {board && gridBounds.rows > 0 && (
          <section className="space-y-3 rounded-2xl border border-zinc-800 bg-zinc-900/60 p-3">
            {/* Key tile & rules bar */}
            <div className="flex flex-wrap items-center justify-between gap-2">
              <button
                type="button"
                onClick={() => setPickKeyMode((v) => !v)}
                className={`inline-flex min-h-[36px] items-center gap-1.5 rounded-lg border px-2.5 py-1 text-xs font-semibold ${
                  pickKeyMode
                    ? 'border-amber-400 bg-amber-500/30 text-amber-100'
                    : 'border-amber-500/40 bg-amber-500/15 text-amber-200'
                }`}
              >
                <span className="text-amber-400">🔑</span>
                <span>
                  {board.key_tile
                    ? `Key: ${keyTileCell?.tile?.letter ?? '?'} (${board.key_tile[0] + 1},${board.key_tile[1] + 1})`
                    : 'Set Key Tile'}
                </span>
              </button>

              <div className="flex items-center gap-2">
                {board.rules.length > 0 && (
                  <button
                    type="button"
                    onClick={() => setRulesExpanded((v) => !v)}
                    className="min-h-[36px] rounded-lg border border-zinc-700 bg-zinc-800 px-2.5 py-1 text-xs font-medium text-zinc-200"
                  >
                    Rules ({board.rules.length}) {rulesExpanded ? '▲' : '▼'}
                  </button>
                )}
                <button
                  type="button"
                  onClick={() => applyAndResolve(board)}
                  disabled={isBusy}
                  className="inline-flex min-h-[36px] items-center gap-1 rounded-lg bg-zinc-800 px-2.5 py-1 text-xs font-medium text-zinc-200 border border-zinc-700 disabled:opacity-50"
                >
                  <span className={resolveMutation.isPending ? 'inline-block animate-spin' : ''}>↻</span>
                  <span>Re-solve</span>
                </button>
              </div>
            </div>

            {rulesExpanded && board.rules.length > 0 && (
              <div className="space-y-1.5 rounded-xl bg-zinc-950/70 p-2.5">
                {board.rules.map((rule, idx) => (
                  <div key={rule.id || idx} className="text-xs">
                    <span className="font-semibold text-emerald-300">
                      {rule.title || rule.id || 'Rule'}:{' '}
                    </span>
                    <span className="text-zinc-300">{rule.text}</span>
                  </div>
                ))}
              </div>
            )}

            {/* Board Grid */}
            <div
              className="grid gap-0.5 rounded-lg bg-zinc-950 p-1"
              style={{
                gridTemplateColumns: `repeat(${gridBounds.cols}, minmax(0, 1fr))`,
              }}
            >
              {Array.from({ length: gridBounds.rows }).map((_, r) =>
                Array.from({ length: gridBounds.cols }).map((__, c) => {
                  const cell = cellMap.get(`${r}:${c}`);
                  const placement = placementMap.get(`${r}:${c}`);
                  const tile = cell?.tile ?? null;
                  const isEditing =
                    editTarget?.kind === 'cell' && editTarget.r === r && editTarget.c === c;
                  const premClass =
                    cell?.premium && PREMIUM_STYLES[cell.premium]
                      ? PREMIUM_STYLES[cell.premium]
                      : 'bg-zinc-900 text-zinc-500 border-zinc-800';

                  return (
                    <button
                      key={`${r}-${c}`}
                      type="button"
                      onClick={() => {
                        if (pickKeyMode && tile?.letter) {
                          handleSelectKeyCell(r, c);
                          return;
                        }
                        setEditTarget({ kind: 'cell', r, c });
                      }}
                      className={`relative aspect-square flex flex-col items-center justify-center rounded border text-[11px] font-bold leading-none select-none transition ${
                        placement
                          ? 'border-emerald-300 bg-emerald-400 text-zinc-950 ring-2 ring-emerald-300/60 z-10'
                          : tile
                            ? tile.needs_review
                              ? 'border-amber-400 bg-amber-100 text-zinc-950'
                              : 'border-amber-200/70 bg-amber-50 text-zinc-950'
                            : premClass
                      } ${isEditing ? 'ring-2 ring-sky-400' : ''}`}
                    >
                      {placement ? (
                        <>
                          <span>{placement.letter}</span>
                          {placement.is_blank && (
                            <span className="text-[7px] font-normal uppercase opacity-80">
                              blk
                            </span>
                          )}
                        </>
                      ) : tile ? (
                        <>
                          <span>{tile.letter || '?'}</span>
                          {tile.value !== null && tile.value !== undefined && (
                            <span className="text-[7px] font-medium text-zinc-600">
                              {tile.value}
                            </span>
                          )}
                        </>
                      ) : (
                        <span className="text-[9px] font-semibold">
                          {getPremiumLabel(cell?.premium)}
                        </span>
                      )}
                    </button>
                  );
                })
              )}
            </div>

            {/* Rack & Extra Tile */}
            <div className="flex flex-wrap items-center justify-between gap-2 pt-1">
              <div className="flex flex-wrap items-center gap-1.5">
                <span className="text-[11px] font-semibold uppercase tracking-wide text-zinc-400 mr-1">
                  Rack
                </span>
                {board.rack.map((tile, idx) => {
                  const isEditing = editTarget?.kind === 'rack' && editTarget.index === idx;
                  return (
                    <button
                      key={idx}
                      type="button"
                      onClick={() => setEditTarget({ kind: 'rack', index: idx })}
                      className={`flex h-11 w-10 flex-col items-center justify-center rounded-lg border font-bold shadow-sm ${
                        tile.needs_review
                          ? 'border-amber-400 bg-amber-100 text-zinc-950'
                          : 'border-amber-200 bg-amber-50 text-zinc-950'
                      } ${isEditing ? 'ring-2 ring-sky-400' : ''}`}
                    >
                      <span className="text-sm leading-none">{tile.letter || '?'}</span>
                      {tile.value !== null && tile.value !== undefined && (
                        <span className="text-[9px] font-medium text-zinc-600">
                          {tile.value}
                        </span>
                      )}
                    </button>
                  );
                })}
              </div>

              {board.extra_tile && (
                <div className="flex items-center gap-1.5">
                  <span className="text-[11px] font-semibold uppercase tracking-wide text-zinc-400">
                    Extra
                  </span>
                  <button
                    type="button"
                    onClick={() => setEditTarget({ kind: 'extra' })}
                    className={`flex h-11 w-10 flex-col items-center justify-center rounded-lg border border-sky-400/70 bg-sky-100 font-bold text-zinc-950 ${
                      editTarget?.kind === 'extra' ? 'ring-2 ring-sky-400' : ''
                    }`}
                  >
                    <span className="text-sm leading-none">
                      {board.extra_tile.letter || '?'}
                    </span>
                  </button>
                </div>
              )}
            </div>

            {/* Inline Tap-to-Edit Drawer */}
            {editTarget && (
              <div className="rounded-xl border border-sky-500/40 bg-zinc-950 p-3 space-y-2.5">
                <div className="flex items-center justify-between gap-2">
                  <span className="text-xs font-semibold text-sky-300">
                    {editTarget.kind === 'cell'
                      ? `Edit Board (${editTarget.r + 1}, ${editTarget.c + 1})`
                      : editTarget.kind === 'rack'
                        ? `Edit Rack Tile #${editTarget.index + 1}`
                        : 'Edit Extra Tile'}
                  </span>
                  <button
                    type="button"
                    onClick={() => setEditTarget(null)}
                    className="rounded px-1.5 py-0.5 text-xs font-bold text-zinc-400 hover:bg-zinc-800"
                    aria-label="Close tile editor"
                  >
                    ✕
                  </button>
                </div>

                {editingTile?.alts && editingTile.alts.length > 0 && (
                  <div className="flex flex-wrap items-center gap-1.5 text-xs">
                    <span className="text-zinc-400">OCR guesses:</span>
                    {editingTile.alts.map((alt) => (
                      <button
                        key={alt}
                        type="button"
                        onClick={() => handleUpdateTargetLetter(alt)}
                        className="min-h-[32px] rounded-md bg-sky-500/20 px-2.5 font-bold text-sky-200 hover:bg-sky-500/40"
                      >
                        {alt}
                      </button>
                    ))}
                  </div>
                )}

                <div className="grid grid-cols-9 gap-1">
                  {ALPHABET.map((ch) => (
                    <button
                      key={ch}
                      type="button"
                      onClick={() => handleUpdateTargetLetter(ch)}
                      className={`min-h-[36px] rounded text-xs font-bold ${
                        editingTile?.letter === ch
                          ? 'bg-sky-500 text-zinc-950'
                          : 'bg-zinc-800 text-zinc-100 hover:bg-zinc-700'
                      }`}
                    >
                      {ch}
                    </button>
                  ))}
                  <button
                    type="button"
                    onClick={() => handleUpdateTargetLetter('?')}
                    className="min-h-[36px] rounded bg-zinc-800 text-xs font-bold text-amber-300 hover:bg-zinc-700"
                  >
                    ?
                  </button>
                </div>

                <div className="flex flex-wrap items-center gap-2 pt-1">
                  {editingTile && (
                    <button
                      type="button"
                      onClick={handleToggleTargetBlank}
                      className={`inline-flex min-h-[36px] items-center gap-1 rounded-lg px-2.5 text-xs font-medium border ${
                        editingTile.is_blank
                          ? 'border-amber-400 bg-amber-500/20 text-amber-200'
                          : 'border-zinc-700 bg-zinc-800 text-zinc-300'
                      }`}
                    >
                      {editingTile.is_blank && <span>✓</span>}
                      <span>Blank tile</span>
                    </button>
                  )}

                  {editTarget.kind === 'cell' && editingTile?.letter && (
                    <button
                      type="button"
                      onClick={() => handleSelectKeyCell(editTarget.r, editTarget.c)}
                      className="inline-flex min-h-[36px] items-center gap-1 rounded-lg border border-amber-500/40 bg-amber-500/15 px-2.5 text-xs font-medium text-amber-200"
                    >
                      <span>🔑</span>
                      <span>Use as Key Tile</span>
                    </button>
                  )}

                  {editTarget.kind === 'cell' && (
                    <button
                      type="button"
                      onClick={() => handleUpdateTargetLetter(null)}
                      className="inline-flex min-h-[36px] items-center rounded-lg border border-rose-500/40 bg-rose-950/50 px-2.5 text-xs font-medium text-rose-200"
                    >
                      Clear Cell
                    </button>
                  )}
                </div>
              </div>
            )}
          </section>
        )}

        {/* Ranked Plays List */}
        {response && (
          <section className="space-y-2">
            <div className="flex items-center justify-between px-1">
              <h2 className="text-sm font-semibold text-zinc-200">
                Top Plays ({plays.length})
              </h2>
              {newlyEnabledKeys.size > 0 && (
                <span className="inline-flex items-center gap-1 rounded-full bg-emerald-500/20 px-2.5 py-0.5 text-xs font-semibold text-emerald-300">
                  <span>✨</span>
                  {newlyEnabledKeys.size} newly unlocked
                </span>
              )}
            </div>

            {plays.length === 0 ? (
              <div className="rounded-xl border border-zinc-800 bg-zinc-900/50 p-4 text-center text-xs text-zinc-400">
                {keyTileMissing
                  ? 'Select the Key Tile above to generate plays.'
                  : 'No valid plays found. Try correcting any misread board or rack tiles.'}
              </div>
            ) : (
              <div className="space-y-2">
                {plays.map((play, idx) => {
                  const key = getScrabblePlayKey(play);
                  const rowKey = getPlayRowKey(play, idx);
                  const isSelected = rowKey === selectedPlayKey;
                  const isNew = newlyEnabledKeys.has(key);

                  return (
                    <button
                      key={rowKey}
                      type="button"
                      onClick={() => setSelectedPlayKey(isSelected ? null : rowKey)}
                      className={`w-full rounded-xl border p-3 text-left transition ${
                        isSelected
                          ? 'border-emerald-400 bg-emerald-950/40'
                          : 'border-zinc-800 bg-zinc-900/70 hover:border-zinc-700'
                      }`}
                    >
                      <div className="flex items-center justify-between gap-2">
                        <div className="flex items-center gap-2 min-w-0">
                          <span className="flex h-6 w-6 shrink-0 items-center justify-center rounded-md bg-zinc-800 text-xs font-bold text-zinc-300">
                            {play.rank}
                          </span>
                          <span className="truncate text-base font-bold tracking-wide text-white">
                            {play.word}
                          </span>
                          {isNew && (
                            <span className="rounded bg-emerald-500 px-1.5 py-0.5 text-[10px] font-bold uppercase text-zinc-950">
                              NEW
                            </span>
                          )}
                          {play.uses_key_tile && (
                            <span className="rounded bg-amber-500/20 px-1.5 py-0.5 text-[10px] font-semibold text-amber-300">
                              KEY
                            </span>
                          )}
                          {play.bingo_bonus > 0 && (
                            <span className="rounded bg-purple-500/20 px-1.5 py-0.5 text-[10px] font-semibold text-purple-300">
                              +{play.bingo_bonus}
                            </span>
                          )}
                        </div>

                        <div className="flex items-center gap-2 shrink-0">
                          <span className="inline-flex items-center gap-0.5 text-xs text-zinc-400">
                            {play.direction === 'across' ? '→' : '↓'}
                            {play.start_r + 1},{play.start_c + 1}
                          </span>
                          <span className="rounded-lg bg-emerald-500/15 px-2.5 py-1 text-sm font-bold text-emerald-300">
                            {play.score}
                          </span>
                        </div>
                      </div>

                      {play.words_formed.length > 0 && (
                        <div className="mt-1.5 flex flex-wrap gap-1.5 text-[11px] text-zinc-400">
                          {play.words_formed.map((wf, i) => (
                            <span key={i} className="rounded bg-zinc-950/70 px-1.5 py-0.5">
                              {wf.word} ({wf.score})
                            </span>
                          ))}
                        </div>
                      )}
                    </button>
                  );
                })}
              </div>
            )}
          </section>
        )}
      </div>
    </div>
  );
}
