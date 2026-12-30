/**
 * ServiceAuthStatus Component
 * Displays clickable status indicators for Spotify and Garmin authentication.
 * Shows Red/Yellow/Green badges based on token status.
 * No auto-trigger on page load - purely informational with user-initiated actions.
 */

'use client';

import { useState } from 'react';
import {
  useAuthStatus,
  useTestSpotifyAuth,
  useTestGarminAuth,
  useSpotifyAuthUrl,
  useSpotifyCallback,
} from '@/hooks/useAuth';

/**
 * Status badge component that displays the current auth state.
 */
function StatusBadge({
  service,
  status,
  onClick,
}: {
  service: 'Spotify' | 'Garmin';
  status: 'ok' | 'expired' | 'rate_limited' | 'error' | 'unknown';
  onClick: () => void;
}) {
  // Determine color based on status
  let bgColor = 'bg-gray-400';
  let textColor = 'text-white';
  let label = 'Unknown';

  if (status === 'ok') {
    bgColor = 'bg-green-500';
    label = 'Valid Token';
  } else if (status === 'rate_limited') {
    bgColor = 'bg-red-500';
    label = 'Rate Limited';
  } else if (status === 'expired' || status === 'error') {
    bgColor = 'bg-yellow-500';
    label = status === 'expired' ? 'Expired' : 'Error';
  } else if (status === 'unknown') {
    bgColor = 'bg-gray-500';
    label = 'Unknown';
  }

  return (
    <button
      onClick={onClick}
      className={`flex items-center gap-2 px-3 py-1.5 rounded-md text-sm font-medium transition-all hover:opacity-80 ${bgColor} ${textColor}`}
      title={`Click to test ${service} connection`}
    >
      <span className="w-2 h-2 rounded-full bg-current" />
      {service}: {label}
    </button>
  );
}

/**
 * ServiceAuthStatus Component
 * Shows status indicators at the top of the Services tab in Admin module.
 */
export default function ServiceAuthStatus() {
  const [showTestResult, setShowTestResult] = useState<{
    service: 'Spotify' | 'Garmin';
    result: string;
  } | null>(null);
  const [showReauth, setShowReauth] = useState(false);
  const [redirectUrl, setRedirectUrl] = useState('');
  const [reauthError, setReauthError] = useState<string | null>(null);

  // Only fetch when explicitly enabled (user is viewing Services tab)
  const { data, isLoading, error, refetch } = useAuthStatus(true);
  const testSpotify = useTestSpotifyAuth();
  const testGarmin = useTestGarminAuth();
  const spotifyAuthUrl = useSpotifyAuthUrl(showReauth);
  const spotifyCallback = useSpotifyCallback();

  // Get status from the response
  const spotifyStatus = data?.services?.Spotify?.status || 'unknown';
  const garminStatus = data?.services?.Garmin?.status || 'unknown';
  const spotifyExpiresUtc: string | null = data?.services?.Spotify?.token_expires_utc ?? null;
  const spotifyDaysLeft = (() => {
    if (!spotifyExpiresUtc) return null;
    const ms = Date.parse(spotifyExpiresUtc) - Date.now();
    if (Number.isNaN(ms)) return null;
    return Math.ceil(ms / (1000 * 60 * 60 * 24));
  })();
  const needsSpotifyReauth =
    spotifyStatus === 'expired' ||
    spotifyStatus === 'error' ||
    (spotifyDaysLeft !== null && spotifyDaysLeft <= 14);

  const handleTestSpotify = () => {
    testSpotify.mutate(undefined, {
      onSuccess: (response) => {
        setShowTestResult({ service: 'Spotify', result: response.message || response.status });
        // Refresh status after test
        refetch();
      },
      onError: (err: any) => {
        setShowTestResult({ service: 'Spotify', result: err.message || 'Test failed' });
      },
    });
  };

  const handleTestGarmin = () => {
    testGarmin.mutate(undefined, {
      onSuccess: (response) => {
        setShowTestResult({ service: 'Garmin', result: response.message || response.status });
        // Refresh status after test
        refetch();
      },
      onError: (err: any) => {
        setShowTestResult({ service: 'Garmin', result: err.message || 'Test failed' });
      },
    });
  };

  const handleRefresh = () => {
    refetch();
  };

  const handleToggleReauth = () => {
    setReauthError(null);
    setShowReauth((prev) => !prev);
  };

  const handleSubmitRedirectUrl = (e: React.FormEvent) => {
    e.preventDefault();
    const trimmed = redirectUrl.trim();
    if (!trimmed) {
      setReauthError('Paste the full redirect URL containing ?code=...');
      return;
    }
    setReauthError(null);
    spotifyCallback.mutate(trimmed, {
      onSuccess: (response) => {
        setRedirectUrl('');
        setShowReauth(false);
        setShowTestResult({
          service: 'Spotify',
          result: response.message || 'Spotify re-authorization successful',
        });
        refetch();
      },
      onError: (err: any) => {
        setReauthError(err?.message || 'Failed to complete Spotify re-authorization');
      },
    });
  };

  return (
    <div className="mb-6 p-4 bg-white dark:bg-gray-800 rounded-lg border border-gray-200 dark:border-gray-700">
      <div className="flex flex-wrap items-center justify-between gap-2 mb-3">
        <h3 className="text-lg font-medium text-gray-900 dark:text-white">
          Service Authentication Status
        </h3>
        <div className="flex items-center gap-2">
          <button
            type="button"
            onClick={handleToggleReauth}
            className={`px-3 py-1.5 text-sm font-medium rounded-md transition-all ${
              needsSpotifyReauth
                ? 'bg-amber-500 text-white hover:bg-amber-600'
                : 'text-gray-600 dark:text-gray-300 bg-gray-100 dark:bg-gray-700 hover:bg-gray-200 dark:hover:bg-gray-600'
            }`}
          >
            {showReauth ? 'Close Spotify Re-auth' : 'Re-authorize Spotify'}
          </button>
          <button
            onClick={handleRefresh}
            disabled={isLoading}
            className="px-3 py-1.5 text-sm font-medium text-gray-600 dark:text-gray-300 bg-gray-100 dark:bg-gray-700 rounded-md hover:bg-gray-200 dark:hover:bg-gray-600 disabled:opacity-50"
          >
            {isLoading ? 'Refreshing...' : 'Refresh Status'}
          </button>
        </div>
      </div>

      <div className="flex flex-wrap gap-3">
        <StatusBadge
          service="Spotify"
          status={spotifyStatus as any}
          onClick={handleTestSpotify}
        />
        <StatusBadge
          service="Garmin"
          status={garminStatus as any}
          onClick={handleTestGarmin}
        />
      </div>

      {/* Inline Spotify Re-authorization Panel */}
      {showReauth && (
        <div className="mt-4 p-4 bg-gray-50 dark:bg-gray-900/40 border border-gray-200 dark:border-gray-700 rounded-md space-y-3">
          <div>
            <p className="text-sm font-medium text-gray-900 dark:text-white">
              Step 1: Approve access on Spotify
            </p>
            <p className="text-xs text-gray-600 dark:text-gray-400 mt-1">
              Open the login page in a new tab and click <strong>Agree</strong>. Your browser will
              redirect to{' '}
              <code className="px-1 py-0.5 bg-gray-200 dark:bg-gray-700 rounded">
                {spotifyAuthUrl.data?.redirect_uri || 'http://127.0.0.1:3000'}?code=...
              </code>{' '}
              (it&apos;s expected if that page fails to load). Copy the entire URL from the address
              bar.
            </p>
            <div className="mt-2">
              {spotifyAuthUrl.isLoading && (
                <span className="text-xs text-gray-500 dark:text-gray-400">
                  Loading Spotify login URL...
                </span>
              )}
              {spotifyAuthUrl.error && (
                <p className="text-xs text-red-600 dark:text-red-400">
                  Failed to load auth URL: {String(spotifyAuthUrl.error)}
                </p>
              )}
              {spotifyAuthUrl.data?.auth_url && (
                <a
                  href={spotifyAuthUrl.data.auth_url}
                  target="_blank"
                  rel="noopener noreferrer"
                  className="inline-block px-3 py-1.5 text-sm font-medium text-white bg-green-600 rounded-md hover:bg-green-700"
                >
                  Open Spotify Login
                </a>
              )}
            </div>
          </div>

          <form onSubmit={handleSubmitRedirectUrl} className="space-y-2">
            <label
              htmlFor="spotify-redirect-url"
              className="block text-sm font-medium text-gray-900 dark:text-white"
            >
              Step 2: Paste the full redirect URL
            </label>
            <div className="flex flex-col sm:flex-row gap-2">
              <input
                id="spotify-redirect-url"
                type="text"
                value={redirectUrl}
                onChange={(e) => setRedirectUrl(e.target.value)}
                placeholder="http://127.0.0.1:3000/?code=..."
                className="flex-1 px-3 py-1.5 text-sm rounded-md border border-gray-300 dark:border-gray-600 bg-white dark:bg-gray-800 text-gray-900 dark:text-white"
              />
              <button
                type="submit"
                disabled={spotifyCallback.isPending}
                className="px-4 py-1.5 text-sm font-medium text-white bg-blue-600 rounded-md hover:bg-blue-700 disabled:opacity-50"
              >
                {spotifyCallback.isPending ? 'Submitting...' : 'Submit'}
              </button>
            </div>
            {reauthError && (
              <p className="text-xs text-red-600 dark:text-red-400">{reauthError}</p>
            )}
          </form>

          <details className="text-xs text-gray-500 dark:text-gray-400">
            <summary className="cursor-pointer hover:underline">
              Fallback: running via SSH on the Pi
            </summary>
            <pre className="mt-2 p-2 bg-gray-100 dark:bg-gray-800 rounded overflow-x-auto">
{`curl -s http://127.0.0.1:8000/api/auth/spotify/auth-url | python3 -c "import sys,json; print(json.load(sys.stdin)['auth_url'])"
read -r -p "Paste redirect URL: " U && REDIR_URL="$U" python3 -c 'import json,os,urllib.request; req=urllib.request.Request("http://127.0.0.1:8000/api/auth/spotify/callback", data=json.dumps({"redirect_url": os.environ["REDIR_URL"]}).encode(), headers={"Content-Type":"application/json"}, method="POST"); print(urllib.request.urlopen(req).read().decode())'`}
            </pre>
          </details>
        </div>
      )}

      {/* Test Result Toast */}
      {showTestResult && (
        <div className="mt-3 p-3 bg-blue-50 dark:bg-blue-900/20 border border-blue-200 dark:border-blue-800 rounded-md">
          <p className="text-sm text-blue-700 dark:text-blue-300">
            <strong>{showTestResult.service} Test Result:</strong> {showTestResult.result}
          </p>
        </div>
      )}

      {/* Error Display */}
      {error && (
        <div className="mt-3 p-3 bg-red-50 dark:bg-red-900/20 border border-red-200 dark:border-red-800 rounded-md">
          <p className="text-sm text-red-700 dark:text-red-300">
            Failed to load auth status: {String(error)}
          </p>
        </div>
      )}

      {/* Token Expiry Info */}
      {spotifyExpiresUtc && (
        <p
          className={`mt-2 text-xs ${
            spotifyDaysLeft !== null && spotifyDaysLeft <= 0
              ? 'text-red-600 dark:text-red-400 font-medium'
              : spotifyDaysLeft !== null && spotifyDaysLeft <= 14
                ? 'text-amber-600 dark:text-amber-400 font-medium'
                : 'text-gray-500 dark:text-gray-400'
          }`}
        >
          Spotify token expires: {spotifyExpiresUtc}
          {spotifyDaysLeft !== null &&
            (spotifyDaysLeft <= 0
              ? ' (expired — re-authorization required)'
              : ` (${spotifyDaysLeft} days left)`)}
        </p>
      )}
    </div>
  );
}