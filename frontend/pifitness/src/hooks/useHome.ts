/**
 * React Query hooks for Home Screen tiles.
 */

import { useQuery } from '@tanstack/react-query';
import { API } from '@/lib/api-client';

export const homeKeys = {
  all: ['home'] as const,
  healthChecks: () => [...homeKeys.all, 'health-checks'] as const,
  calorieDeficit: () => [...homeKeys.all, 'calorie-deficit'] as const,
  weightSummary: () => [...homeKeys.all, 'weight-summary'] as const,
};

/**
 * Fetch the latest database health check result per check_name.
 */
export function useHealthChecks() {
  return useQuery({
    queryKey: homeKeys.healthChecks(),
    queryFn: () => API.admin.getHealthChecks(),
    staleTime: 30_000,
  });
}

/**
 * Fetch the rolling 24-hour active calorie deficit series and base burn rate.
 */
export function useCalorieDeficit() {
  return useQuery({
    queryKey: homeKeys.calorieDeficit(),
    queryFn: () => API.health.getCalorieDeficit(),
    staleTime: 30_000,
  });
}

/**
 * Fetch the Weight tile summary, 30-day history, target periods, and projection.
 */
export function useWeightSummary() {
  return useQuery({
    queryKey: homeKeys.weightSummary(),
    queryFn: () => API.health.getWeightSummary(),
    staleTime: 30_000,
  });
}
