'use client';

import React from 'react';
import { MISSING_VALUE } from '@/lib/comparison-metrics';

export interface RankMedalProps {
  /** All-time rank (1 = fastest), or null when unranked. */
  rank: number | null;
  /** Total comparable attempts on the course or segment. */
  total: number;
  /** Display style: header pill ("1 of 12") or inline segment row ("1/12"). */
  variant?: 'pill' | 'row';
}

const MEDAL_PALETTE: Record<1 | 2 | 3, { fill: string; rim: string; text: string; label: string }> = {
  1: { fill: '#f5a623', rim: '#ffd166', text: '#3b2200', label: '#ffd166' },
  2: { fill: '#c6cde0', rim: '#e4e9f5', text: '#232c40', label: '#e8edf5' },
  3: { fill: '#d08652', rim: '#e6a678', text: '#2e1708', label: '#f0a978' },
};

function MedalIcon({ rank, size = 20 }: { rank: 1 | 2 | 3; size?: number }) {
  const palette = MEDAL_PALETTE[rank];
  return (
    <svg
      width={size}
      height={size}
      viewBox="0 0 24 24"
      fill="none"
      aria-hidden="true"
      className="shrink-0"
    >
      <path d="M7.5 2H11L12.5 8.5H9.5L7.5 2Z" fill="#5698f5" />
      <path d="M16.5 2H13L11.5 8.5H14.5L16.5 2Z" fill="#3e7ce0" />
      <circle cx="12" cy="14.5" r="7.25" fill={palette.fill} stroke={palette.rim} strokeWidth="1.25" />
      <text
        x="12"
        y="17.8"
        textAnchor="middle"
        fontSize="9.5"
        fontWeight="700"
        fill={palette.text}
        fontFamily="ui-sans-serif, system-ui, sans-serif"
      >
        {rank}
      </text>
    </svg>
  );
}

/**
 * Displays a rank with a gold/silver/bronze SVG medal for ranks 1–3
 * and plain rank text for 4+.
 */
export function RankMedal({ rank, total, variant = 'pill' }: RankMedalProps): React.JSX.Element {
  const isMedal = rank === 1 || rank === 2 || rank === 3;
  const labelColor = isMedal ? MEDAL_PALETTE[rank].label : '#c5d0e2';

  if (rank == null || total <= 0) {
    if (variant === 'row') {
      return (
        <span className="inline-flex items-center text-sm tabular-nums text-[#7f8fa8]">
          {MISSING_VALUE}
        </span>
      );
    }
    return (
      <span className="inline-flex shrink-0 items-center whitespace-nowrap rounded-full border border-[#2c3a55] bg-[#26334f] px-2.5 py-1 text-xs font-semibold text-[#7f8fa8]">
        Rank {MISSING_VALUE}
      </span>
    );
  }

  if (variant === 'row') {
    return (
      <span
        className="inline-flex items-center justify-end gap-1.5 text-sm font-medium tabular-nums"
        style={{ color: isMedal ? '#e8edf5' : '#c5d0e2' }}
        aria-label={`Rank ${rank} of ${total}`}
      >
        {isMedal ? <MedalIcon rank={rank} size={18} /> : <span className="w-[18px] shrink-0" aria-hidden="true" />}
        <span>
          {rank}/{total}
        </span>
      </span>
    );
  }

  return (
    <span
      className="inline-flex shrink-0 items-center gap-1 whitespace-nowrap rounded-full border border-[#2c3a55] bg-[#26334f] px-2.5 py-1 text-xs font-semibold tabular-nums"
      style={{ color: labelColor }}
      aria-label={`All-time rank ${rank} of ${total}`}
    >
      {isMedal ? <MedalIcon rank={rank} size={16} /> : null}
      <span>
        {rank} of {total}
      </span>
    </span>
  );
}
