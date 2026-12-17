'use client';

import { useEffect } from 'react';

/**
 * ServiceWorkerRegister Component
 * Registers the PWA service worker for offline caching per UI Principles R10.
 */
export default function ServiceWorkerRegister() {
  useEffect(() => {
    if (typeof window === 'undefined' || !('serviceWorker' in navigator)) {
      return;
    }

    // Avoid registering the offline cache worker in local Next.js dev mode,
    // and unregister any previously active worker so dev navigation/HMR stays fresh.
    if (process.env.NODE_ENV !== 'production') {
      navigator.serviceWorker.getRegistrations().then((registrations) => {
        registrations.forEach((registration) => {
          registration.unregister().catch(() => {});
        });
      }).catch(() => {});
      return;
    }

    navigator.serviceWorker
      .register('/sw.js')
      .then((registration) => {
        // Listen for updates
        registration.onupdatefound = () => {
          const installingWorker = registration.installing;
          if (installingWorker) {
            installingWorker.onstatechange = () => {
              if (installingWorker.state === 'installed' && navigator.serviceWorker.controller) {
                // New content is available
              }
            };
          }
        };
      })
      .catch(() => {
        // Service worker registration can fail in unsupported environments or security contexts
      });
  }, []);

  return null;
}
