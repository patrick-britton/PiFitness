/**
 * Modular Home Screen tile registry.
 *
 * Each entry defines an id, sort order, optional layout span, optional
 * `visibleWhen(now)` predicate for future time-of-day rules, and its React
 * component. Conditional status tiles omit `visibleWhen` and self-hide when
 * their condition is clear.
 */

import type { HomeTileDefinition } from '@/lib/types/home-contract';
import FailingTasksTile from './FailingTasksTile';
import DbHealthTile from './DbHealthTile';
import CalorieDeficitTile from './CalorieDeficitTile';
import WeightTile from './WeightTile';
import QuickLogTile from './QuickLogTile';

export const HOME_TILES: HomeTileDefinition[] = [
  {
    id: 'failing-tasks',
    order: 10,
    span: 'compact',
    Component: FailingTasksTile,
  },
  {
    id: 'db-health',
    order: 20,
    span: 'compact',
    Component: DbHealthTile,
  },
  {
    id: 'calorie-deficit',
    order: 30,
    span: 'full',
    Component: CalorieDeficitTile,
  },
  {
    id: 'weight',
    order: 35,
    span: 'full',
    Component: WeightTile,
  },
  {
    id: 'quick-log',
    order: 40,
    span: 'full',
    Component: QuickLogTile,
  },
];

/**
 * Return home tiles visible at the given timestamp, ordered for display.
 */
export function getVisibleHomeTiles(now: Date = new Date()): HomeTileDefinition[] {
  return HOME_TILES.filter((tile) => (tile.visibleWhen ? tile.visibleWhen(now) : true)).sort(
    (a, b) => a.order - b.order
  );
}
