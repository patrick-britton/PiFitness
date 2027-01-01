/**
 * Health Module Page
 * Inline tab navigation matching admin module pattern.
 * Sub-pages: Intake (photo uploads + cm body dimensions), Targets & Cycles.
 */

'use client';

import { useCallback, useRef, useState, type ChangeEvent, type FormEvent } from 'react';
import { useQueryClient } from '@tanstack/react-query';
import { useViewportStore } from '../../stores/viewportStore';
import { useUIStore, MODULE_SUB_PAGES } from '../../stores/uiStore';
import { API } from '@/lib/api-client';
import { homeKeys } from '@/hooks/useHome';
import * as Icons from '@mui/icons-material';

const TABS = MODULE_SUB_PAGES.health;

type TabId = (typeof TABS)[number]['id'];

interface StatusMessage {
  kind: 'success' | 'error';
  text: string;
}

function todayIsoDate(): string {
  const now = new Date();
  const year = now.getFullYear();
  const month = String(now.getMonth() + 1).padStart(2, '0');
  const day = String(now.getDate()).padStart(2, '0');
  return `${year}-${month}-${day}`;
}

function PhotoUploadCard({
  photoType,
  label,
}: {
  photoType: 'front' | 'side';
  label: string;
}) {
  const inputRef = useRef<HTMLInputElement | null>(null);
  const [selectedFile, setSelectedFile] = useState<File | null>(null);
  const [submitting, setSubmitting] = useState(false);
  const [status, setStatus] = useState<StatusMessage | null>(null);

  const handleFileChange = (e: ChangeEvent<HTMLInputElement>) => {
    const file = e.target.files?.[0] ?? null;
    setSelectedFile(file);
    setStatus(null);
  };

  const handleUpload = async () => {
    if (!selectedFile) return;
    setSubmitting(true);
    setStatus(null);
    try {
      const res = await API.health.uploadPhoto(photoType, selectedFile);
      setStatus({ kind: 'success', text: `Saved ${res.file_name}` });
      setSelectedFile(null);
      if (inputRef.current) {
        inputRef.current.value = '';
      }
    } catch (err) {
      setStatus({
        kind: 'error',
        text: err instanceof Error ? err.message : 'Failed to upload photo.',
      });
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <div className="rounded-lg border border-gray-200 dark:border-gray-700 bg-white dark:bg-gray-800 p-4 shadow-sm flex flex-col gap-3">
      <div className="flex items-center justify-between gap-2">
        <h3 className="text-sm font-semibold text-gray-900 dark:text-white">{label}</h3>
        <Icons.CameraAlt className="w-4 h-4 text-blue-500 dark:text-blue-400" />
      </div>

      <input
        ref={inputRef}
        type="file"
        accept="image/*"
        onChange={handleFileChange}
        disabled={submitting}
        className="block w-full text-xs text-gray-600 dark:text-gray-300 file:mr-3 file:rounded-md file:border-0 file:bg-blue-50 file:px-3 file:py-1.5 file:text-xs file:font-medium file:text-blue-700 hover:file:bg-blue-100 dark:file:bg-blue-950/60 dark:file:text-blue-300"
      />

      {selectedFile && (
        <p className="text-xs text-gray-500 dark:text-gray-400 truncate">
          {selectedFile.name}
        </p>
      )}

      <button
        type="button"
        onClick={handleUpload}
        disabled={!selectedFile || submitting}
        className="w-full rounded-md bg-blue-600 px-3 py-2 text-sm font-medium text-white hover:bg-blue-700 disabled:opacity-50 disabled:cursor-not-allowed transition-colors"
      >
        {submitting ? 'Uploading…' : `Upload ${label}`}
      </button>

      {status && (
        <p
          role="status"
          className={`text-xs break-words ${
            status.kind === 'success'
              ? 'text-emerald-600 dark:text-emerald-400'
              : 'text-red-600 dark:text-red-400'
          }`}
        >
          {status.text}
        </p>
      )}
    </div>
  );
}

function IntakeTab() {
  const [buttCm, setButtCm] = useState('');
  const [waistCm, setWaistCm] = useState('');
  const [stomachCm, setStomachCm] = useState('');
  const [chestCm, setChestCm] = useState('');
  const [submitting, setSubmitting] = useState(false);
  const [status, setStatus] = useState<StatusMessage | null>(null);

  const handleDimensionsSubmit = async (e: FormEvent) => {
    e.preventDefault();
    const butt = Number(buttCm);
    const waist = Number(waistCm);
    const stomach = Number(stomachCm);
    const chest = Number(chestCm);

    if (
      !Number.isFinite(butt) || butt <= 0 ||
      !Number.isFinite(waist) || waist <= 0 ||
      !Number.isFinite(stomach) || stomach <= 0 ||
      !Number.isFinite(chest) || chest <= 0
    ) {
      setStatus({ kind: 'error', text: 'Enter positive numbers in cm for all four measurements.' });
      return;
    }

    setSubmitting(true);
    setStatus(null);
    try {
      await API.health.addDimensions({
        butt_cm: butt,
        waist_cm: waist,
        stomach_cm: stomach,
        chest_cm: chest,
      });
      setStatus({ kind: 'success', text: 'Body dimensions saved.' });
      setButtCm('');
      setWaistCm('');
      setStomachCm('');
      setChestCm('');
    } catch (err) {
      setStatus({
        kind: 'error',
        text: err instanceof Error ? err.message : 'Failed to save body dimensions.',
      });
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <div className="space-y-6">
      <section aria-labelledby="photo-intake-heading" className="space-y-3">
        <h2 id="photo-intake-heading" className="text-base font-semibold text-gray-900 dark:text-white">
          Progress Photos
        </h2>
        <div className="grid grid-cols-1 sm:grid-cols-2 gap-3">
          <PhotoUploadCard photoType="front" label="Front Photo" />
          <PhotoUploadCard photoType="side" label="Side Photo" />
        </div>
      </section>

      <section
        aria-labelledby="dimensions-heading"
        className="rounded-lg border border-gray-200 dark:border-gray-700 bg-white dark:bg-gray-800 p-4 shadow-sm space-y-4"
      >
        <div className="flex items-center justify-between gap-2">
          <h2 id="dimensions-heading" className="text-base font-semibold text-gray-900 dark:text-white">
            Body Dimensions (cm)
          </h2>
          <Icons.Straighten className="w-5 h-5 text-blue-500 dark:text-blue-400" />
        </div>

        <form onSubmit={handleDimensionsSubmit} className="space-y-4">
          <div className="grid grid-cols-2 gap-3">
            <label className="block space-y-1">
              <span className="text-xs font-medium text-gray-700 dark:text-gray-300">Butt (cm)</span>
              <input
                type="number"
                step="0.1"
                min="0.1"
                required
                value={buttCm}
                onChange={(e) => setButtCm(e.target.value)}
                disabled={submitting}
                placeholder="e.g. 98.5"
                className="w-full rounded-md border border-gray-300 dark:border-gray-600 bg-white dark:bg-gray-900 px-3 py-2 text-sm text-gray-900 dark:text-gray-100 focus:border-blue-500 focus:outline-none focus:ring-1 focus:ring-blue-500"
              />
            </label>

            <label className="block space-y-1">
              <span className="text-xs font-medium text-gray-700 dark:text-gray-300">Waist (cm)</span>
              <input
                type="number"
                step="0.1"
                min="0.1"
                required
                value={waistCm}
                onChange={(e) => setWaistCm(e.target.value)}
                disabled={submitting}
                placeholder="e.g. 84.0"
                className="w-full rounded-md border border-gray-300 dark:border-gray-600 bg-white dark:bg-gray-900 px-3 py-2 text-sm text-gray-900 dark:text-gray-100 focus:border-blue-500 focus:outline-none focus:ring-1 focus:ring-blue-500"
              />
            </label>

            <label className="block space-y-1">
              <span className="text-xs font-medium text-gray-700 dark:text-gray-300">Belly (cm)</span>
              <input
                type="number"
                step="0.1"
                min="0.1"
                required
                value={stomachCm}
                onChange={(e) => setStomachCm(e.target.value)}
                disabled={submitting}
                placeholder="e.g. 89.0"
                className="w-full rounded-md border border-gray-300 dark:border-gray-600 bg-white dark:bg-gray-900 px-3 py-2 text-sm text-gray-900 dark:text-gray-100 focus:border-blue-500 focus:outline-none focus:ring-1 focus:ring-blue-500"
              />
            </label>

            <label className="block space-y-1">
              <span className="text-xs font-medium text-gray-700 dark:text-gray-300">Chest (cm)</span>
              <input
                type="number"
                step="0.1"
                min="0.1"
                required
                value={chestCm}
                onChange={(e) => setChestCm(e.target.value)}
                disabled={submitting}
                placeholder="e.g. 102.0"
                className="w-full rounded-md border border-gray-300 dark:border-gray-600 bg-white dark:bg-gray-900 px-3 py-2 text-sm text-gray-900 dark:text-gray-100 focus:border-blue-500 focus:outline-none focus:ring-1 focus:ring-blue-500"
              />
            </label>
          </div>

          <button
            type="submit"
            disabled={submitting}
            className="w-full rounded-md bg-blue-600 px-4 py-2 text-sm font-medium text-white hover:bg-blue-700 disabled:opacity-50 disabled:cursor-not-allowed transition-colors"
          >
            {submitting ? 'Saving…' : 'Save Dimensions'}
          </button>

          {status && (
            <p
              role="status"
              className={`text-xs ${
                status.kind === 'success'
                  ? 'text-emerald-600 dark:text-emerald-400'
                  : 'text-red-600 dark:text-red-400'
              }`}
            >
              {status.text}
            </p>
          )}
        </form>
      </section>
    </div>
  );
}

function TargetsAndCyclesTab() {
  const queryClient = useQueryClient();

  const [cycleDate, setCycleDate] = useState(() => todayIsoDate());
  const [cycleName, setCycleName] = useState('');
  const [cycleSubmitting, setCycleSubmitting] = useState(false);
  const [cycleStatus, setCycleStatus] = useState<StatusMessage | null>(null);

  const [targetWeightLb, setTargetWeightLb] = useState('');
  const [targetDate, setTargetDate] = useState('');
  const [targetSubmitting, setTargetSubmitting] = useState(false);
  const [targetStatus, setTargetStatus] = useState<StatusMessage | null>(null);

  const defaultCycleName = cycleDate ? `Cycle ${cycleDate}` : 'Cycle YYYY-MM-DD';

  const handleCycleSubmit = async (e: FormEvent) => {
    e.preventDefault();
    if (!cycleDate) {
      setCycleStatus({ kind: 'error', text: 'Select a cycle start date.' });
      return;
    }

    setCycleSubmitting(true);
    setCycleStatus(null);
    try {
      const effectiveName = cycleName.trim() || `Cycle ${cycleDate}`;
      await API.health.addTrainingCycle({
        cycle_start_date: cycleDate,
        cycle_name: effectiveName,
      });
      setCycleStatus({ kind: 'success', text: `Saved training cycle "${effectiveName}".` });
      setCycleName('');
    } catch (err) {
      setCycleStatus({
        kind: 'error',
        text: err instanceof Error ? err.message : 'Failed to save training cycle.',
      });
    } finally {
      setCycleSubmitting(false);
    }
  };

  const handleTargetSubmit = async (e: FormEvent) => {
    e.preventDefault();
    const weightVal = Number(targetWeightLb);
    if (!Number.isFinite(weightVal) || weightVal <= 0) {
      setTargetStatus({ kind: 'error', text: 'Enter a valid target weight in pounds.' });
      return;
    }

    setTargetSubmitting(true);
    setTargetStatus(null);
    try {
      await API.health.addWeightTarget({
        weight_lb: weightVal,
        target_date: targetDate ? targetDate : null,
      });
      await queryClient.invalidateQueries({ queryKey: homeKeys.weightSummary() });
      setTargetStatus({
        kind: 'success',
        text: targetDate
          ? `Saved weight target ${weightVal.toFixed(1)} lb by ${targetDate}.`
          : `Saved weight target ${weightVal.toFixed(1)} lb.`,
      });
      setTargetWeightLb('');
      setTargetDate('');
    } catch (err) {
      setTargetStatus({
        kind: 'error',
        text: err instanceof Error ? err.message : 'Failed to save weight target.',
      });
    } finally {
      setTargetSubmitting(false);
    }
  };

  return (
    <div className="space-y-6">
      <section
        aria-labelledby="training-cycle-heading"
        className="rounded-lg border border-gray-200 dark:border-gray-700 bg-white dark:bg-gray-800 p-4 shadow-sm space-y-4"
      >
        <div className="flex items-center justify-between gap-2">
          <h2 id="training-cycle-heading" className="text-base font-semibold text-gray-900 dark:text-white">
            Training Cycle
          </h2>
          <Icons.Repeat className="w-5 h-5 text-blue-500 dark:text-blue-400" />
        </div>

        <form onSubmit={handleCycleSubmit} className="space-y-4">
          <label className="block space-y-1">
            <span className="text-xs font-medium text-gray-700 dark:text-gray-300">Start Date</span>
            <input
              type="date"
              required
              value={cycleDate}
              onChange={(e) => setCycleDate(e.target.value)}
              disabled={cycleSubmitting}
              className="w-full rounded-md border border-gray-300 dark:border-gray-600 bg-white dark:bg-gray-900 px-3 py-2 text-sm text-gray-900 dark:text-gray-100 focus:border-blue-500 focus:outline-none focus:ring-1 focus:ring-blue-500"
            />
          </label>

          <label className="block space-y-1">
            <span className="text-xs font-medium text-gray-700 dark:text-gray-300">
              Cycle Name (optional)
            </span>
            <input
              type="text"
              value={cycleName}
              onChange={(e) => setCycleName(e.target.value)}
              disabled={cycleSubmitting}
              placeholder={defaultCycleName}
              className="w-full rounded-md border border-gray-300 dark:border-gray-600 bg-white dark:bg-gray-900 px-3 py-2 text-sm text-gray-900 dark:text-gray-100 focus:border-blue-500 focus:outline-none focus:ring-1 focus:ring-blue-500"
            />
          </label>

          <button
            type="submit"
            disabled={cycleSubmitting}
            className="w-full rounded-md bg-blue-600 px-4 py-2 text-sm font-medium text-white hover:bg-blue-700 disabled:opacity-50 disabled:cursor-not-allowed transition-colors"
          >
            {cycleSubmitting ? 'Saving…' : 'Save Training Cycle'}
          </button>

          {cycleStatus && (
            <p
              role="status"
              className={`text-xs ${
                cycleStatus.kind === 'success'
                  ? 'text-emerald-600 dark:text-emerald-400'
                  : 'text-red-600 dark:text-red-400'
              }`}
            >
              {cycleStatus.text}
            </p>
          )}
        </form>
      </section>

      <section
        aria-labelledby="weight-target-heading"
        className="rounded-lg border border-gray-200 dark:border-gray-700 bg-white dark:bg-gray-800 p-4 shadow-sm space-y-4"
      >
        <div className="flex items-center justify-between gap-2">
          <h2 id="weight-target-heading" className="text-base font-semibold text-gray-900 dark:text-white">
            Weight Target
          </h2>
          <Icons.TrackChanges className="w-5 h-5 text-blue-500 dark:text-blue-400" />
        </div>

        <form onSubmit={handleTargetSubmit} className="space-y-4">
          <label className="block space-y-1">
            <span className="text-xs font-medium text-gray-700 dark:text-gray-300">
              Target Weight (lb)
            </span>
            <input
              type="number"
              step="0.1"
              min="1"
              required
              value={targetWeightLb}
              onChange={(e) => setTargetWeightLb(e.target.value)}
              disabled={targetSubmitting}
              placeholder="e.g. 180.0"
              className="w-full rounded-md border border-gray-300 dark:border-gray-600 bg-white dark:bg-gray-900 px-3 py-2 text-sm text-gray-900 dark:text-gray-100 focus:border-blue-500 focus:outline-none focus:ring-1 focus:ring-blue-500"
            />
          </label>

          <label className="block space-y-1">
            <span className="text-xs font-medium text-gray-700 dark:text-gray-300">
              Target Attainment Date (optional)
            </span>
            <input
              type="date"
              value={targetDate}
              onChange={(e) => setTargetDate(e.target.value)}
              disabled={targetSubmitting}
              className="w-full rounded-md border border-gray-300 dark:border-gray-600 bg-white dark:bg-gray-900 px-3 py-2 text-sm text-gray-900 dark:text-gray-100 focus:border-blue-500 focus:outline-none focus:ring-1 focus:ring-blue-500"
            />
          </label>

          <button
            type="submit"
            disabled={targetSubmitting}
            className="w-full rounded-md bg-blue-600 px-4 py-2 text-sm font-medium text-white hover:bg-blue-700 disabled:opacity-50 disabled:cursor-not-allowed transition-colors"
          >
            {targetSubmitting ? 'Saving…' : 'Save Weight Target'}
          </button>

          {targetStatus && (
            <p
              role="status"
              className={`text-xs ${
                targetStatus.kind === 'success'
                  ? 'text-emerald-600 dark:text-emerald-400'
                  : 'text-red-600 dark:text-red-400'
              }`}
            >
              {targetStatus.text}
            </p>
          )}
        </form>
      </section>
    </div>
  );
}

export default function HealthPage() {
  const { activeSubPage, setActiveSubPage } = useUIStore();
  const { layoutVariant } = useViewportStore();
  const isDesktop = layoutVariant === 'desktop';
  const isLandscape = layoutVariant === 'landscape';

  const activeTabConfig = TABS.find((t) => t.id === activeSubPage) || TABS[0];
  const activeTab = activeTabConfig.id;

  const handleTabChange = useCallback((tabId: TabId) => {
    setActiveSubPage(tabId);
  }, [setActiveSubPage]);

  const getIcon = (iconName: string) => {
    const IconComponent = (Icons as any)[iconName];
    return IconComponent ? <IconComponent className="w-5 h-5" /> : null;
  };

  return (
    <div className="min-h-screen bg-gray-50 dark:bg-gray-900">
      {/* Page Header */}
      <div className="bg-white dark:bg-gray-800 border-b border-gray-200 dark:border-gray-700 px-4 py-3 sm:px-6">
        <div>
          <h1 className="text-2xl font-bold text-gray-900 dark:text-white">Health</h1>
          <p className="text-sm text-gray-500 dark:text-gray-400 mt-0.5">
            {activeTabConfig.label}
          </p>
        </div>
      </div>

      {/* Tab Navigation — Desktop (full labels) */}
      {isDesktop && (
        <div className="bg-white dark:bg-gray-800 border-b border-gray-200 dark:border-gray-700">
          <nav className="flex overflow-x-auto px-4 sm:px-6" aria-label="Health Tabs">
            {TABS.map((tab) => (
              <button
                key={tab.id}
                onClick={() => handleTabChange(tab.id)}
                className={`flex items-center gap-2 px-4 py-3 text-sm font-medium border-b-2 whitespace-nowrap transition-colors ${
                  activeTab === tab.id
                    ? 'border-blue-500 text-blue-600 dark:text-blue-400 dark:border-blue-400'
                    : 'border-transparent text-gray-500 hover:text-gray-700 hover:border-gray-300 dark:text-gray-400 dark:hover:text-gray-200 dark:hover:border-gray-600'
                }`}
              >
                <span className="text-base">{getIcon(tab.iconName)}</span>
                {tab.label}
              </button>
            ))}
          </nav>
        </div>
      )}

      {/* Tab Navigation — Landscape (icon-only horizontal scroll) */}
      {isLandscape && (
        <div className="bg-white dark:bg-gray-800 border-b border-gray-200 dark:border-gray-700">
          <nav className="flex overflow-x-auto px-2" aria-label="Health Tabs">
            {TABS.map((tab) => (
              <button
                key={tab.id}
                onClick={() => handleTabChange(tab.id)}
                className={`flex items-center justify-center px-3 py-2 text-sm font-medium border-b-2 whitespace-nowrap transition-colors ${
                  activeTab === tab.id
                    ? 'border-blue-500 text-blue-600 dark:text-blue-400 dark:border-blue-400'
                    : 'border-transparent text-gray-500 hover:text-gray-700 hover:border-gray-300 dark:text-gray-400 dark:hover:text-gray-200 dark:hover:border-gray-600'
                }`}
                title={tab.label}
              >
                <span className="text-lg">{getIcon(tab.iconName)}</span>
              </button>
            ))}
          </nav>
        </div>
      )}

      {/* Active Tab Content */}
      <div className="p-4 sm:p-6">
        <div className="max-w-3xl mx-auto">
          {activeTab === 'targets-cycles' ? <TargetsAndCyclesTab /> : <IntakeTab />}
        </div>
      </div>
    </div>
  );
}
