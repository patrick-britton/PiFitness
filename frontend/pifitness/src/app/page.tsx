'use client';

/**
 * Home Page
 * Modular tile grid for the root route '/'.
 */

import React, { useMemo } from 'react';
import IsrcDupeHomeBanner from './components/IsrcDupeHomeBanner';
import { getVisibleHomeTiles } from './components/home/tileRegistry';

export default function HomePage() {
  const tiles = useMemo(() => getVisibleHomeTiles(new Date()), []);

  return (
    <div className="min-h-screen bg-gray-50 dark:bg-gray-900 px-3 sm:px-4 py-6 overflow-x-hidden">
      <div className="mx-auto w-full max-w-2xl space-y-3">
        <IsrcDupeHomeBanner />

        <div className="grid grid-cols-1 sm:grid-cols-2 gap-3">
          {tiles.map((tile) => {
            const TileComponent = tile.Component;
            const spanClass = tile.span === 'compact' ? 'sm:col-span-1' : 'sm:col-span-2';
            return (
              <div key={tile.id} className={`${spanClass} empty:hidden min-w-0`}>
                <TileComponent />
              </div>
            );
          })}
        </div>
      </div>
    </div>
  );
}
