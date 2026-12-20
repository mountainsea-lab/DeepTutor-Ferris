"use client";

import Tooltip from "@/shared/ui/Tooltip";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { useTranslation } from "react-i18next";
import {
  AlertTriangle,
  CheckCircle2,
  ChevronRight,
  Download,
  FileText,
  Folder,
  FolderOpen,
  FolderSearch,
  Github,
  Layers,
  Loader2,
  Pause,
  Plus,
  RefreshCw,
  Search,
  ShieldAlert,
  Trash2,
  X,
} from "lucide-react";
import {
  addGitHubSource,
  importGitHubBatch,
  listGitHubSources,
  previewGitHubSource,
  removeGitHubSource,
  syncGitHubSources,
  type GitHubPreviewFile,
  type GitHubPreviewResult,
  type GitHubSource,
  type GitHubSyncResult,
} from "@/features/knowledge/api/sources";
import { formatKnowledgeTimestamp } from "@/lib/knowledge-helpers";

interface KbGitHubSourcesSectionProps {
  kbName: string;
}

type FileFilterTab = "all" | "pending" | "synced" | "large";

interface BatchRunProgress {
  currentBatch: number;
  totalBatches: number;
  importedFiles: number;
  downloadedBytes: number;
}

interface ImportSummaryNotice {
  kind: "success" | "paused";
  text: string;
  backgroundIndexing: boolean;
}

const GLOB_PRESETS: Array<{ label: string; glob: string; useT?: boolean }> = [
  { label: "PDF (*.pdf)", glob: "*.pdf" },
  { label: "Markdown (*.md)", glob: "*.md" },
  { label: "All docs", glob: "*.{pdf,md,txt,docx}", useT: true },
];

const BATCH_SIZE_OPTIONS = [3, 5, 10, 20];
const INITIAL_VISIBLE_DIRS = 12;

function formatBytesClient(bytes: number): string {
  const kb = 1024;
  const mb = 1024 * 1024;
  const gb = 1024 * 1024 * 1024;
  if (bytes >= gb) return `${(bytes / gb).toFixed(2)} GB`;
  if (bytes >= mb) return `${(bytes / mb).toFixed(1)} MB`;
  if (bytes >= kb) return `${(bytes / kb).toFixed(1)} KB`;
  return `${bytes} B`;
}

function normalizeFolderPath(raw: string): string {
  return raw.replace(/\\/g, "/").replace(/^\/+|\/+$/g, "");
}

function chunkSelectedFiles(
  files: GitHubPreviewFile[],
  maxBatchFiles: number,
  maxBatchBytes: number,
): GitHubPreviewFile[][] {
  const limitFiles = Math.max(1, maxBatchFiles);
  const limitBytes = Math.max(1024, maxBatchBytes);
  const batches: GitHubPreviewFile[][] = [];
  let current: GitHubPreviewFile[] = [];
  let currentBytes = 0;

  for (const file of files) {
    const wouldExceed =
      current.length > 0 &&
      (current.length >= limitFiles || currentBytes + file.size > limitBytes);
    if (wouldExceed) {
      batches.push(current);
      current = [];
      currentBytes = 0;
    }
    current.push(file);
    currentBytes += file.size;
  }
  if (current.length > 0) {
    batches.push(current);
  }
  return batches;
}

export default function KbGitHubSourcesSection({
  kbName,
}: KbGitHubSourcesSectionProps) {
  const { t } = useTranslation();
  const [sources, setSources] = useState<GitHubSource[]>([]);
  const [loading, setLoading] = useState(true);
  const [showForm, setShowForm] = useState(false);
  const [syncing, setSyncing] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [oversizedSourceId, setOversizedSourceId] = useState<string | null>(
    null,
  );
  const [notice, setNotice] = useState<ImportSummaryNotice | null>(null);

  // Inline form state
  const [repoInput, setRepoInput] = useState("");
  const [branchInput, setBranchInput] = useState("main");
  const [pathInput, setPathInput] = useState("");
  const [globInput, setGlobInput] = useState("*.md");
  const [submitting, setSubmitting] = useState(false);

  // Pre-flight preview & batch selector state
  const [preview, setPreview] = useState<GitHubPreviewResult | null>(null);
  const [previewSourceId, setPreviewSourceId] = useState<string | null>(null);
  const [previewLoading, setPreviewLoading] = useState(false);
  const [selectedPaths, setSelectedPaths] = useState<Set<string>>(new Set());
  const [fileFilter, setFileFilter] = useState<FileFilterTab>("pending");
  const [fileQuery, setFileQuery] = useState("");
  const [batchSize, setBatchSize] = useState<number>(5);
  const [showAllDirs, setShowAllDirs] = useState(false);

  // Batch execution state
  const [importing, setImporting] = useState(false);
  const [pausing, setPausing] = useState(false);
  const [batchProgress, setBatchProgress] = useState<BatchRunProgress | null>(
    null,
  );
  const pauseRequestedRef = useRef(false);

  const refresh = useCallback(async () => {
    try {
      const list = await listGitHubSources(kbName);
      setSources(list);
      return list;
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
      return [];
    } finally {
      setLoading(false);
    }
  }, [kbName]);

  useEffect(() => {
    void refresh();
  }, [refresh]);

  const runPreview = useCallback(
    async (opts: {
      sourceId?: string | null;
      repo?: string;
      branch?: string;
      path?: string;
      glob?: string;
      syncFormInputs?: boolean;
      preserveSelection?: boolean;
    }) => {
      setPreviewLoading(true);
      setError(null);
      setOversizedSourceId(null);
      try {
        const res = await previewGitHubSource(kbName, {
          ...(opts.sourceId ? { source_id: opts.sourceId } : {}),
          ...(opts.repo !== undefined ? { repo: opts.repo } : {}),
          ...(opts.branch !== undefined && opts.branch.trim() !== ""
            ? { branch: opts.branch.trim() }
            : {}),
          ...(opts.path !== undefined ? { path: opts.path } : {}),
          ...(opts.glob !== undefined && opts.glob.trim() !== ""
            ? { glob: opts.glob.trim() }
            : {}),
        });
        setPreview(res);
        setPreviewSourceId(opts.sourceId ?? null);
        setShowAllDirs(false);
        if (opts.syncFormInputs) {
          setBranchInput(res.branch);
          setPathInput(res.path);
          setGlobInput(res.glob);
        }
        setSelectedPaths((prev) => {
          if (!opts.preserveSelection) return new Set();
          const syncedSet = new Set(
            res.files.filter((f) => f.already_synced).map((f) => f.path),
          );
          const next = new Set<string>();
          for (const p of prev) {
            if (!syncedSet.has(p)) next.add(p);
          }
          return next;
        });
        if (!opts.preserveSelection) {
          setFileFilter(res.pending_files > 0 ? "pending" : "all");
          setFileQuery("");
        }
      } catch (err) {
        setError(err instanceof Error ? err.message : String(err));
      } finally {
        setPreviewLoading(false);
      }
    },
    [kbName],
  );

  const handleScanFromForm = async () => {
    const repo = repoInput.trim();
    if (!repo) return;
    setNotice(null);
    await runPreview({
      sourceId: null,
      repo,
      branch:
        branchInput.trim() === "" || branchInput.trim() === "main"
          ? undefined
          : branchInput.trim(),
      path: pathInput.trim(),
      glob: globInput.trim() || "*.md",
      syncFormInputs: true,
    });
  };

  const handleOpenSourceBrowser = async (source: GitHubSource) => {
    setNotice(null);
    setShowForm(false);
    await runPreview({
      sourceId: source.id,
      repo: source.repo,
      branch: source.branch,
      path: source.path,
      glob: source.glob,
    });
  };

  const handleAdd = async () => {
    const repo = repoInput.trim();
    if (!repo) return;
    setSubmitting(true);
    setError(null);
    try {
      await addGitHubSource(kbName, {
        repo,
        branch: branchInput.trim() || "main",
        path: pathInput.trim(),
        glob: globInput.trim() || "*.md",
      });
      setRepoInput("");
      setBranchInput("main");
      setPathInput("");
      setGlobInput("*.md");
      setShowForm(false);
      await refresh();
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setSubmitting(false);
    }
  };

  const handleRemove = async (sourceId: string) => {
    setError(null);
    try {
      await removeGitHubSource(kbName, sourceId);
      if (previewSourceId === sourceId) {
        setPreview(null);
        setPreviewSourceId(null);
        setSelectedPaths(new Set());
      }
      await refresh();
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    }
  };

  const handleSync = async () => {
    setSyncing(true);
    setError(null);
    setNotice(null);
    setOversizedSourceId(null);
    try {
      const results: GitHubSyncResult[] = await syncGitHubSources(kbName);
      const failed = results.filter((r) => !r.ok);
      if (failed.length > 0) {
        const needsSelection = failed.find((r) => r.requires_selection);
        if (needsSelection) {
          setOversizedSourceId(needsSelection.source_id);
        }
        setError(
          failed
            .map((r) => `${r.repo}: ${r.error ?? "unknown error"}`)
            .join("\n"),
        );
      } else if (results.length > 0) {
        const added = results.reduce((sum, r) => sum + (r.files_added || 0), 0);
        const updated = results.reduce(
          (sum, r) => sum + (r.files_updated || 0),
          0,
        );
        const bytes = results.reduce(
          (sum, r) => sum + (r.downloaded_bytes || 0),
          0,
        );
        const remaining = results.reduce(
          (sum, r) => sum + (r.remaining_files || 0),
          0,
        );
        const bg = results.some((r) => r.indexing_mode === "background");
        if (added > 0 || updated > 0) {
          setNotice({
            kind: "success",
            text: t(
              "Imported {{added}} added, {{updated}} updated ({{size}}). Remaining pending: {{remaining}}.",
              {
                added,
                updated,
                size: formatBytesClient(bytes),
                remaining,
              },
            ),
            backgroundIndexing: bg,
          });
        }
      }
      await refresh();
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setSyncing(false);
    }
  };

  const ensurePreviewSourceSaved = useCallback(
    async (activePreview: GitHubPreviewResult): Promise<string> => {
      if (previewSourceId) return previewSourceId;
      const existing = sources.find(
        (s) =>
          s.repo === activePreview.repo &&
          s.branch === activePreview.branch &&
          normalizeFolderPath(s.path) ===
            normalizeFolderPath(activePreview.path) &&
          s.glob === activePreview.glob,
      );
      if (existing) {
        setPreviewSourceId(existing.id);
        return existing.id;
      }
      const created = await addGitHubSource(kbName, {
        repo: activePreview.repo,
        branch: activePreview.branch,
        path: activePreview.path,
        glob: activePreview.glob,
      });
      setPreviewSourceId(created.id);
      setShowForm(false);
      await refresh();
      return created.id;
    },
    [kbName, previewSourceId, refresh, sources],
  );

  const selectedFileObjs = useMemo(() => {
    if (!preview) return [];
    return preview.files.filter(
      (f) => selectedPaths.has(f.path) && f.selectable,
    );
  }, [preview, selectedPaths]);

  const selectedTotalBytes = useMemo(
    () => selectedFileObjs.reduce((sum, f) => sum + f.size, 0),
    [selectedFileObjs],
  );

  const plannedSelectedBatches = useMemo(() => {
    if (!preview || selectedFileObjs.length === 0) return [];
    return chunkSelectedFiles(
      selectedFileObjs,
      Math.min(batchSize, preview.limits.max_batch_files),
      preview.limits.max_batch_bytes,
    );
  }, [batchSize, preview, selectedFileObjs]);

  const handleImportSelected = async () => {
    if (!preview || plannedSelectedBatches.length === 0) return;
    setImporting(true);
    setPausing(false);
    setError(null);
    setNotice(null);
    pauseRequestedRef.current = false;

    let totalAdded = 0;
    let totalUpdated = 0;
    let totalBytes = 0;
    let lastRemaining = preview.pending_files;
    let bgIndexing = false;
    let completedBatches = 0;
    let activeSourceId = previewSourceId;

    try {
      activeSourceId = await ensurePreviewSourceSaved(preview);
      const totalBatches = plannedSelectedBatches.length;

      for (let i = 0; i < totalBatches; i++) {
        if (pauseRequestedRef.current) {
          break;
        }
        const batchFiles = plannedSelectedBatches[i];
        setBatchProgress({
          currentBatch: i + 1,
          totalBatches,
          importedFiles: totalAdded + totalUpdated,
          downloadedBytes: totalBytes,
        });

        const res = await importGitHubBatch(kbName, activeSourceId, {
          selected_paths: batchFiles.map((f) => f.path),
          path_prefix: preview.path,
          allow_oversized: true,
          reindex: true,
        });

        totalAdded += res.files_added;
        totalUpdated += res.files_updated;
        totalBytes += res.downloaded_bytes;
        lastRemaining = res.remaining_files;
        if (res.indexing_mode === "background") bgIndexing = true;
        completedBatches = i + 1;

        setBatchProgress({
          currentBatch: i + 1,
          totalBatches,
          importedFiles: totalAdded + totalUpdated,
          downloadedBytes: totalBytes,
        });

        if (!res.ok && res.error) {
          setError(res.error);
          break;
        }
      }

      if (pauseRequestedRef.current && completedBatches < totalBatches) {
        setNotice({
          kind: "paused",
          text: t(
            "Import paused after batch {{completed}}/{{total}}. Imported {{imported}} file(s); click again to resume remaining files.",
            {
              completed: completedBatches,
              total: totalBatches,
              imported: totalAdded + totalUpdated,
            },
          ),
          backgroundIndexing: bgIndexing,
        });
      } else {
        setNotice({
          kind: "success",
          text: t(
            "Imported {{added}} added, {{updated}} updated ({{size}}). Remaining pending: {{remaining}}.",
            {
              added: totalAdded,
              updated: totalUpdated,
              size: formatBytesClient(totalBytes),
              remaining: lastRemaining,
            },
          ),
          backgroundIndexing: bgIndexing,
        });
      }

      await refresh();
      await runPreview({
        sourceId: activeSourceId,
        repo: preview.repo,
        branch: preview.branch,
        path: preview.path,
        glob: preview.glob,
        preserveSelection: pauseRequestedRef.current,
      });
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setImporting(false);
      setPausing(false);
      setBatchProgress(null);
      pauseRequestedRef.current = false;
    }
  };

  const handleImportNextBatch = async () => {
    if (!preview || preview.pending_files === 0) return;
    setImporting(true);
    setPausing(false);
    setError(null);
    setNotice(null);

    try {
      const activeSourceId = await ensurePreviewSourceSaved(preview);
      setBatchProgress({
        currentBatch: 1,
        totalBatches: 1,
        importedFiles: 0,
        downloadedBytes: 0,
      });
      const res = await importGitHubBatch(kbName, activeSourceId, {
        path_prefix: preview.path,
        batch_limit: batchSize,
        max_batch_bytes: preview.limits.max_batch_bytes,
        reindex: true,
      });
      if (!res.ok && res.error) {
        setError(res.error);
      } else {
        setNotice({
          kind: "success",
          text: t(
            "Imported {{added}} added, {{updated}} updated ({{size}}). Remaining pending: {{remaining}}.",
            {
              added: res.files_added,
              updated: res.files_updated,
              size: res.downloaded_size_human,
              remaining: res.remaining_files,
            },
          ),
          backgroundIndexing: res.indexing_mode === "background",
        });
      }
      await refresh();
      await runPreview({
        sourceId: activeSourceId,
        repo: preview.repo,
        branch: preview.branch,
        path: preview.path,
        glob: preview.glob,
      });
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setImporting(false);
      setBatchProgress(null);
    }
  };

  const handleDrillToPath = async (nextPath: string) => {
    if (!preview) return;
    const clean = normalizeFolderPath(nextPath);
    await runPreview({
      sourceId: previewSourceId,
      repo: preview.repo,
      branch: preview.branch,
      path: clean,
      glob: preview.glob,
      syncFormInputs: previewSourceId === null,
    });
  };

  const filteredFiles = useMemo(() => {
    if (!preview) return [];
    const q = fileQuery.trim().toLowerCase();
    return preview.files.filter((f) => {
      if (fileFilter === "pending" && f.already_synced) return false;
      if (fileFilter === "synced" && !f.already_synced) return false;
      if (fileFilter === "large" && !f.oversized) return false;
      if (
        q &&
        !f.name.toLowerCase().includes(q) &&
        !f.path.toLowerCase().includes(q)
      ) {
        return false;
      }
      return true;
    });
  }, [fileFilter, fileQuery, preview]);

  const toggleFile = (filePath: string) => {
    setSelectedPaths((prev) => {
      const next = new Set(prev);
      if (next.has(filePath)) next.delete(filePath);
      else next.add(filePath);
      return next;
    });
  };

  const handleSelectVisiblePending = () => {
    setSelectedPaths((prev) => {
      const next = new Set(prev);
      for (const f of filteredFiles) {
        if (!f.already_synced && f.selectable) {
          next.add(f.path);
        }
      }
      return next;
    });
  };

  const handleSelectBatchOne = () => {
    if (!preview) return;
    const next = new Set<string>();
    for (const f of preview.files) {
      if (f.batch_index === 1 && !f.already_synced && f.selectable) {
        next.add(f.path);
      }
    }
    setSelectedPaths(next);
  };

  if (loading) {
    return (
      <div className="flex items-center justify-center py-10">
        <Loader2 className="h-4 w-4 animate-spin text-[var(--muted-foreground)]" />
      </div>
    );
  }

  const riskTier = !preview
    ? "safe"
    : preview.total_files > 0 && preview.pending_files === 0
      ? "synced"
      : preview.truncated ||
          preview.pending_bytes >= 500 * 1024 * 1024 ||
          preview.pending_files > 100
        ? "danger"
        : preview.requires_selection
          ? "warning"
          : "safe";

  const breadcrumbs = preview
    ? normalizeFolderPath(preview.path).split("/").filter(Boolean)
    : [];

  const maxDirBytes = preview
    ? Math.max(1, ...preview.directories.map((d) => d.total_bytes))
    : 1;

  const visibleDirs = preview
    ? showAllDirs
      ? preview.directories
      : preview.directories.slice(0, INITIAL_VISIBLE_DIRS)
    : [];

  const oversizedSource = oversizedSourceId
    ? sources.find((s) => s.id === oversizedSourceId) ?? null
    : null;

  return (
    <div className="space-y-5">
      {/* Header row */}
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <div className="text-[13px] font-medium text-[var(--foreground)]">
            {t("GitHub Sources")}
          </div>
          <p className="mt-0.5 text-[11.5px] text-[var(--muted-foreground)]">
            {t(
              "Preview GitHub repositories, inspect folder sizes, and selectively batch-import Markdown, PDF, or textbook documents.",
            )}
          </p>
        </div>
        <div className="flex items-center gap-2">
          <button
            type="button"
            onClick={() => void handleSync()}
            disabled={syncing || importing || sources.length === 0}
            className="inline-flex items-center gap-1.5 rounded-md border border-[var(--border)] bg-[var(--background)] px-2.5 py-1 text-[12px] font-medium text-[var(--foreground)] transition-colors hover:bg-[var(--muted)] disabled:opacity-50"
          >
            {syncing ? (
              <Loader2 className="h-3 w-3 animate-spin" />
            ) : (
              <RefreshCw className="h-3 w-3" />
            )}
            {syncing ? t("Syncing…") : t("Sync now")}
          </button>
          <button
            type="button"
            onClick={() => setShowForm((v) => !v)}
            className="inline-flex items-center gap-1.5 rounded-md bg-[var(--primary)] px-2.5 py-1 text-[12px] font-medium text-[var(--primary-foreground)] transition-opacity hover:opacity-90"
          >
            <Plus className="h-3 w-3" />
            {t("Add source")}
          </button>
        </div>
      </div>

      {/* Error banner */}
      {error && (
        <div className="space-y-2 rounded-md border border-red-200 bg-red-50/60 p-2.5 text-[11.5px] text-red-700 dark:border-red-900/60 dark:bg-red-950/20 dark:text-red-300">
          <div className="whitespace-pre-line">{error}</div>
          {oversizedSource && (
            <button
              type="button"
              onClick={() => void handleOpenSourceBrowser(oversizedSource)}
              className="inline-flex items-center gap-1.5 rounded-md border border-red-300 bg-white px-2.5 py-1 text-[11.5px] font-medium text-red-700 transition-colors hover:bg-red-50 dark:border-red-800 dark:bg-red-950/60 dark:text-red-200 dark:hover:bg-red-900/50"
            >
              <FolderSearch className="h-3.5 w-3.5" />
              {t("Open folder & batch picker")}
            </button>
          )}
        </div>
      )}

      {/* Import summary notice */}
      {notice && (
        <div
          className={
            notice.kind === "paused"
              ? "rounded-md border border-amber-200 bg-amber-50/70 p-2.5 text-[11.5px] text-amber-800 dark:border-amber-900/60 dark:bg-amber-950/25 dark:text-amber-200"
              : "rounded-md border border-emerald-200 bg-emerald-50/70 p-2.5 text-[11.5px] text-emerald-800 dark:border-emerald-900/60 dark:bg-emerald-950/25 dark:text-emerald-200"
          }
        >
          <div className="flex items-start justify-between gap-2">
            <div className="space-y-1">
              <div className="flex items-center gap-1.5 font-medium">
                {notice.kind === "paused" ? (
                  <Pause className="h-3.5 w-3.5 shrink-0" />
                ) : (
                  <CheckCircle2 className="h-3.5 w-3.5 shrink-0" />
                )}
                <span>{notice.text}</span>
              </div>
              {notice.backgroundIndexing && (
                <p className="text-[11px] opacity-90">
                  {t(
                    "Large files are being parsed and indexed in the background. Check the Index versions tab for progress.",
                  )}
                </p>
              )}
            </div>
            <button
              type="button"
              onClick={() => setNotice(null)}
              aria-label={t("Close")}
              className="rounded p-0.5 opacity-70 hover:opacity-100"
            >
              <X className="h-3.5 w-3.5" />
            </button>
          </div>
        </div>
      )}

      {/* Add / Scan form */}
      {showForm && (
        <div className="space-y-3 rounded-lg border border-[var(--border)] bg-[var(--background)] p-3">
          <div className="grid gap-3 sm:grid-cols-2">
            <FormField label={t("Repo (owner/name)")}>
              <input
                type="text"
                value={repoInput}
                onChange={(e) => setRepoInput(e.target.value)}
                placeholder={t(
                  "e.g. HKUDS/DeepTutor or https://github.com/TapXWorld/ChinaTextbook.git",
                )}
                className="w-full rounded-md border border-[var(--border)] bg-[var(--card)] px-2.5 py-1.5 text-[12.5px] text-[var(--foreground)] outline-none focus:border-[var(--primary)]"
              />
            </FormField>
            <FormField label={t("Branch")}>
              <input
                type="text"
                value={branchInput}
                onChange={(e) => setBranchInput(e.target.value)}
                placeholder={t("main or master")}
                className="w-full rounded-md border border-[var(--border)] bg-[var(--card)] px-2.5 py-1.5 text-[12.5px] text-[var(--foreground)] outline-none focus:border-[var(--primary)]"
              />
            </FormField>
            <FormField
              label={t("Path prefix")}
              help={t("e.g. docs/ — leave empty for root")}
            >
              <input
                type="text"
                value={pathInput}
                onChange={(e) => setPathInput(e.target.value)}
                placeholder={t("e.g. docs/ or 高中/英语/")}
                className="w-full rounded-md border border-[var(--border)] bg-[var(--card)] px-2.5 py-1.5 text-[12.5px] text-[var(--foreground)] outline-none focus:border-[var(--primary)]"
              />
            </FormField>
            <FormField label={t("Glob pattern")}>
              <div className="space-y-1.5">
                <input
                  type="text"
                  value={globInput}
                  onChange={(e) => setGlobInput(e.target.value)}
                  placeholder={t("*.pdf or *.md")}
                  className="w-full rounded-md border border-[var(--border)] bg-[var(--card)] px-2.5 py-1.5 text-[12.5px] text-[var(--foreground)] outline-none focus:border-[var(--primary)]"
                />
                <div className="flex flex-wrap gap-1">
                  {GLOB_PRESETS.map((preset) => {
                    const active = globInput.trim() === preset.glob;
                    return (
                      <button
                        key={preset.glob}
                        type="button"
                        onClick={() => setGlobInput(preset.glob)}
                        className={
                          active
                            ? "rounded border border-[var(--primary)] bg-[var(--primary)]/10 px-1.5 py-0.5 text-[10.5px] font-medium text-[var(--primary)]"
                            : "rounded border border-[var(--border)] bg-[var(--card)] px-1.5 py-0.5 text-[10.5px] text-[var(--muted-foreground)] transition-colors hover:border-[var(--foreground)]/30 hover:text-[var(--foreground)]"
                        }
                      >
                        {preset.useT ? t(preset.label) : preset.label}
                      </button>
                    );
                  })}
                </div>
              </div>
            </FormField>
          </div>
          <div className="flex flex-wrap items-center gap-2">
            <button
              type="button"
              onClick={() => void handleScanFromForm()}
              disabled={previewLoading || submitting || !repoInput.trim()}
              className="inline-flex items-center gap-1.5 rounded-md bg-[var(--primary)] px-3 py-1.5 text-[12px] font-medium text-[var(--primary-foreground)] transition-opacity hover:opacity-90 disabled:opacity-50"
            >
              {previewLoading ? (
                <Loader2 className="h-3.5 w-3.5 animate-spin" />
              ) : (
                <FolderSearch className="h-3.5 w-3.5" />
              )}
              {previewLoading ? t("Scanning…") : t("Scan & preview")}
            </button>
            <button
              type="button"
              onClick={() => void handleAdd()}
              disabled={submitting || previewLoading || !repoInput.trim()}
              className="inline-flex items-center gap-1.5 rounded-md border border-[var(--border)] bg-[var(--card)] px-3 py-1.5 text-[12px] font-medium text-[var(--foreground)] transition-colors hover:bg-[var(--muted)] disabled:opacity-50"
            >
              {submitting && <Loader2 className="h-3 w-3 animate-spin" />}
              {t("Add")}
            </button>
            <button
              type="button"
              onClick={() => setShowForm(false)}
              className="rounded-md px-3 py-1.5 text-[12px] font-medium text-[var(--muted-foreground)] transition-colors hover:text-[var(--foreground)]"
            >
              {t("Cancel")}
            </button>
          </div>
        </div>
      )}

      {/* Interactive Pre-flight Explorer & Selective Batch Import Panel */}
      {preview && (
        <div className="overflow-hidden rounded-lg border border-[var(--border)] bg-[var(--background)]">
          {/* Explorer header */}
          <div className="flex flex-wrap items-center justify-between gap-2 border-b border-[var(--border)] bg-[var(--card)] px-3 py-2.5">
            <div className="flex min-w-0 flex-wrap items-center gap-2">
              <Github className="h-4 w-4 shrink-0 text-[var(--foreground)]" />
              <span className="truncate text-[12.5px] font-semibold text-[var(--foreground)]">
                {preview.repo}
              </span>
              <span className="rounded bg-[var(--muted)] px-1.5 py-0.5 font-mono text-[10.5px] text-[var(--muted-foreground)]">
                @{preview.branch}
              </span>
              <span className="rounded bg-[var(--muted)] px-1.5 py-0.5 font-mono text-[10.5px] text-[var(--muted-foreground)]">
                {preview.glob}
              </span>
            </div>
            <div className="flex items-center gap-1.5">
              <Tooltip label={t("Refresh")} side="top">
                <button
                  type="button"
                  disabled={previewLoading || importing}
                  onClick={() =>
                    void runPreview({
                      sourceId: previewSourceId,
                      repo: preview.repo,
                      branch: preview.branch,
                      path: preview.path,
                      glob: preview.glob,
                    })
                  }
                  aria-label={t("Refresh")}
                  className="rounded-md p-1.5 text-[var(--muted-foreground)] transition-colors hover:bg-[var(--muted)] hover:text-[var(--foreground)] disabled:opacity-50"
                >
                  <RefreshCw
                    className={`h-3.5 w-3.5 ${previewLoading ? "animate-spin" : ""}`}
                  />
                </button>
              </Tooltip>
              <Tooltip label={t("Close")} side="top">
                <button
                  type="button"
                  disabled={importing}
                  onClick={() => {
                    setPreview(null);
                    setPreviewSourceId(null);
                    setSelectedPaths(new Set());
                  }}
                  aria-label={t("Close")}
                  className="rounded-md p-1.5 text-[var(--muted-foreground)] transition-colors hover:bg-[var(--muted)] hover:text-[var(--foreground)] disabled:opacity-50"
                >
                  <X className="h-3.5 w-3.5" />
                </button>
              </Tooltip>
            </div>
          </div>

          <div className="space-y-3 p-3">
            {/* Three-tier Size Guardrail Banner */}
            <div
              className={
                riskTier === "danger"
                  ? "rounded-md border border-red-200 bg-red-50/70 p-2.5 text-red-800 dark:border-red-900/60 dark:bg-red-950/25 dark:text-red-200"
                  : riskTier === "warning"
                    ? "rounded-md border border-amber-200 bg-amber-50/70 p-2.5 text-amber-900 dark:border-amber-900/60 dark:bg-amber-950/25 dark:text-amber-200"
                    : "rounded-md border border-emerald-200 bg-emerald-50/70 p-2.5 text-emerald-900 dark:border-emerald-900/60 dark:bg-emerald-950/25 dark:text-emerald-200"
              }
            >
              <div className="flex items-start gap-2">
                {riskTier === "danger" ? (
                  <ShieldAlert className="mt-0.5 h-4 w-4 shrink-0" />
                ) : riskTier === "warning" ? (
                  <AlertTriangle className="mt-0.5 h-4 w-4 shrink-0" />
                ) : (
                  <CheckCircle2 className="mt-0.5 h-4 w-4 shrink-0" />
                )}
                <div className="min-w-0 flex-1 space-y-1">
                  <div className="text-[12px] font-semibold">
                    {riskTier === "danger"
                      ? t(
                          "Oversized repository — narrow folder or import in batches",
                        )
                      : riskTier === "warning"
                        ? t(
                            "Large scope — selective or batch import recommended",
                          )
                        : riskTier === "synced"
                          ? t("All matched files are already synced")
                          : t("Safe scope — ready to import")}
                  </div>
                  <div className="flex flex-wrap gap-x-3 gap-y-1 text-[11px] opacity-90">
                    <span>
                      {t("Total {{count}} files ({{size}})", {
                        count: preview.total_files,
                        size: preview.total_size_human,
                      })}
                    </span>
                    <span>
                      {t("Pending {{count}} ({{size}})", {
                        count: preview.pending_files,
                        size: preview.pending_size_human,
                      })}
                    </span>
                    <span>
                      {t("Synced {{count}}", {
                        count: preview.already_synced_files,
                      })}
                    </span>
                    {preview.oversized_files_count > 0 && (
                      <span className="font-medium">
                        {t("Large (>50 MB): {{count}}", {
                          count: preview.oversized_files_count,
                        })}
                      </span>
                    )}
                    {preview.total_batches > 1 && (
                      <span>
                        {t("Suggested batches: {{count}}", {
                          count: preview.total_batches,
                        })}
                      </span>
                    )}
                  </div>
                  {preview.warnings.length > 0 && (
                    <ul className="list-disc space-y-0.5 pl-4 text-[11px] opacity-90">
                      {preview.warnings.map((w, idx) => (
                        <li key={idx}>{w}</li>
                      ))}
                    </ul>
                  )}
                </div>
              </div>
            </div>

            {/* Breadcrumbs */}
            <div className="flex flex-wrap items-center gap-1 text-[11.5px]">
              <button
                type="button"
                disabled={previewLoading || importing}
                onClick={() => void handleDrillToPath("")}
                className={
                  breadcrumbs.length === 0
                    ? "rounded px-1.5 py-0.5 font-medium text-[var(--foreground)]"
                    : "rounded px-1.5 py-0.5 text-[var(--muted-foreground)] transition-colors hover:bg-[var(--muted)] hover:text-[var(--foreground)]"
                }
              >
                {t("Root")}
              </button>
              {breadcrumbs.map((seg, idx) => {
                const target = breadcrumbs.slice(0, idx + 1).join("/");
                const isLast = idx === breadcrumbs.length - 1;
                return (
                  <span key={target} className="inline-flex items-center gap-1">
                    <ChevronRight className="h-3 w-3 text-[var(--muted-foreground)]" />
                    <button
                      type="button"
                      disabled={previewLoading || importing || isLast}
                      onClick={() => void handleDrillToPath(target)}
                      className={
                        isLast
                          ? "rounded px-1.5 py-0.5 font-medium text-[var(--foreground)]"
                          : "rounded px-1.5 py-0.5 text-[var(--muted-foreground)] transition-colors hover:bg-[var(--muted)] hover:text-[var(--foreground)]"
                      }
                    >
                      {seg}
                    </button>
                  </span>
                );
              })}
              {previewLoading && (
                <Loader2 className="ml-1 h-3.5 w-3.5 animate-spin text-[var(--muted-foreground)]" />
              )}
            </div>

            {/* Directory Size Breakdown Cards */}
            {preview.directories.length > 0 && (
              <div className="space-y-1.5">
                <div className="text-[11px] font-medium text-[var(--muted-foreground)]">
                  {t("Folders (click to drill down)")}
                </div>
                <div className="grid gap-1.5 sm:grid-cols-2 lg:grid-cols-3">
                  {visibleDirs.map((dir) => {
                    const cleanDir = normalizeFolderPath(dir.path);
                    const isCurrentRoot =
                      cleanDir === normalizeFolderPath(preview.path);
                    const displayLabel = isCurrentRoot
                      ? cleanDir || "/"
                      : cleanDir.split("/").pop() || cleanDir;
                    const barPct = Math.max(
                      4,
                      Math.round((dir.total_bytes / maxDirBytes) * 100),
                    );
                    return (
                      <button
                        key={dir.path}
                        type="button"
                        disabled={previewLoading || importing || isCurrentRoot}
                        onClick={() => void handleDrillToPath(cleanDir)}
                        className="group flex flex-col gap-1 rounded-md border border-[var(--border)] bg-[var(--card)] px-2.5 py-2 text-left transition-colors hover:border-[var(--primary)]/50 hover:bg-[var(--muted)]/50 disabled:cursor-default disabled:opacity-75"
                      >
                        <div className="flex items-center justify-between gap-2">
                          <span className="flex min-w-0 items-center gap-1.5 text-[12px] font-medium text-[var(--foreground)]">
                            <Folder className="h-3.5 w-3.5 shrink-0 text-[var(--primary)]" />
                            <span className="truncate">{displayLabel}</span>
                          </span>
                          <span className="shrink-0 font-mono text-[10.5px] text-[var(--muted-foreground)]">
                            {dir.total_size_human}
                          </span>
                        </div>
                        <div className="flex items-center justify-between text-[10.5px] text-[var(--muted-foreground)]">
                          <span>
                            {dir.pending_count}/{dir.file_count} {t("Pending")}
                          </span>
                          {!isCurrentRoot && (
                            <ChevronRight className="h-3 w-3 opacity-50 transition-transform group-hover:translate-x-0.5 group-hover:opacity-100" />
                          )}
                        </div>
                        <div className="h-1 w-full overflow-hidden rounded-full bg-[var(--muted)]">
                          <div
                            className="h-full rounded-full bg-[var(--primary)]/70"
                            style={{ width: `${barPct}%` }}
                          />
                        </div>
                      </button>
                    );
                  })}
                </div>
                {preview.directories.length > INITIAL_VISIBLE_DIRS && (
                  <button
                    type="button"
                    onClick={() => setShowAllDirs((v) => !v)}
                    className="text-[11px] font-medium text-[var(--primary)] hover:underline"
                  >
                    {showAllDirs
                      ? t("Show fewer folders")
                      : t("Show all {{count}} folders", {
                          count: preview.directories.length,
                        })}
                  </button>
                )}
              </div>
            )}

            {/* File filter bar & search */}
            <div className="flex flex-wrap items-center justify-between gap-2 border-t border-[var(--border)] pt-2.5">
              <div className="flex flex-wrap items-center gap-1">
                {(
                  [
                    { id: "pending", label: t("Pending"), count: preview.pending_files },
                    { id: "all", label: t("All"), count: preview.files.length },
                    {
                      id: "synced",
                      label: t("Synced"),
                      count: preview.already_synced_files,
                    },
                    ...(preview.oversized_files_count > 0
                      ? [
                          {
                            id: "large" as FileFilterTab,
                            label: t("Large"),
                            count: preview.oversized_files_count,
                          },
                        ]
                      : []),
                  ] as Array<{ id: FileFilterTab; label: string; count: number }>
                ).map((tab) => (
                  <button
                    key={tab.id}
                    type="button"
                    onClick={() => setFileFilter(tab.id)}
                    className={
                      fileFilter === tab.id
                        ? "rounded-md bg-[var(--primary)] px-2 py-0.5 text-[11px] font-medium text-[var(--primary-foreground)]"
                        : "rounded-md border border-[var(--border)] bg-[var(--card)] px-2 py-0.5 text-[11px] text-[var(--muted-foreground)] hover:text-[var(--foreground)]"
                    }
                  >
                    {tab.label} ({tab.count})
                  </button>
                ))}
              </div>
              <div className="relative min-w-[160px] flex-1 sm:max-w-[240px]">
                <Search className="pointer-events-none absolute left-2 top-1/2 h-3.5 w-3.5 -translate-y-1/2 text-[var(--muted-foreground)]" />
                <input
                  type="text"
                  value={fileQuery}
                  onChange={(e) => setFileQuery(e.target.value)}
                  placeholder={t("Search files…")}
                  className="w-full rounded-md border border-[var(--border)] bg-[var(--card)] py-1 pl-7 pr-2 text-[11.5px] text-[var(--foreground)] outline-none focus:border-[var(--primary)]"
                />
              </div>
            </div>

            {/* Bulk selection helpers */}
            <div className="flex flex-wrap items-center gap-2 text-[11px]">
              <button
                type="button"
                disabled={importing || filteredFiles.length === 0}
                onClick={handleSelectVisiblePending}
                className="font-medium text-[var(--primary)] hover:underline disabled:opacity-40"
              >
                {t("Select visible")}
              </button>
              {preview.suggested_batches.length > 0 && (
                <button
                  type="button"
                  disabled={importing}
                  onClick={handleSelectBatchOne}
                  className="font-medium text-[var(--primary)] hover:underline disabled:opacity-40"
                >
                  {t("Select Batch #1")}
                </button>
              )}
              {selectedPaths.size > 0 && (
                <button
                  type="button"
                  disabled={importing}
                  onClick={() => setSelectedPaths(new Set())}
                  className="text-[var(--muted-foreground)] hover:text-[var(--foreground)] disabled:opacity-40"
                >
                  {t("Clear")}
                </button>
              )}
            </div>

            {/* Scrollable file checklist */}
            <div className="max-h-72 divide-y divide-[var(--border)] overflow-y-auto rounded-md border border-[var(--border)] bg-[var(--card)]">
              {filteredFiles.length === 0 ? (
                <div className="py-6 text-center text-[11.5px] text-[var(--muted-foreground)]">
                  {t("No files match the current filter.")}
                </div>
              ) : (
                filteredFiles.map((file) => {
                  const checked = selectedPaths.has(file.path);
                  return (
                    <label
                      key={file.path}
                      className={`flex items-center gap-2.5 px-2.5 py-1.5 text-[12px] transition-colors ${
                        file.selectable
                          ? "cursor-pointer hover:bg-[var(--muted)]/50"
                          : "cursor-not-allowed opacity-60"
                      }`}
                    >
                      <input
                        type="checkbox"
                        checked={checked}
                        disabled={!file.selectable || importing}
                        onChange={() => toggleFile(file.path)}
                        className="h-3.5 w-3.5 shrink-0 rounded border-[var(--border)] accent-[var(--primary)]"
                      />
                      <FileText className="h-3.5 w-3.5 shrink-0 text-[var(--muted-foreground)]" />
                      <div className="min-w-0 flex-1">
                        <div className="truncate font-medium text-[var(--foreground)]">
                          {file.name}
                        </div>
                        {file.directory !== "/" && (
                          <div className="truncate font-mono text-[10px] text-[var(--muted-foreground)]">
                            {file.directory}
                          </div>
                        )}
                      </div>
                      <div className="flex shrink-0 items-center gap-1.5">
                        {file.already_synced && (
                          <span className="rounded bg-emerald-500/15 px-1.5 py-0.5 text-[10px] font-medium text-emerald-700 dark:text-emerald-300">
                            {t("Synced")}
                          </span>
                        )}
                        {!file.selectable ? (
                          <span className="rounded bg-red-500/15 px-1.5 py-0.5 text-[10px] font-medium text-red-700 dark:text-red-300">
                            {t(">200 MB limit")}
                          </span>
                        ) : (
                          file.oversized && (
                            <span className="rounded bg-amber-500/15 px-1.5 py-0.5 text-[10px] font-medium text-amber-800 dark:text-amber-300">
                              {t(">50 MB")}
                            </span>
                          )
                        )}
                        {file.batch_index !== null && !file.already_synced && (
                          <span className="hidden rounded bg-[var(--muted)] px-1.5 py-0.5 text-[10px] text-[var(--muted-foreground)] sm:inline">
                            {t("Batch #{{index}}", { index: file.batch_index })}
                          </span>
                        )}
                        <span className="w-16 text-right font-mono text-[11px] text-[var(--muted-foreground)]">
                          {file.size_human}
                        </span>
                      </div>
                    </label>
                  );
                })
              )}
            </div>

            {preview.files_omitted > 0 && (
              <p className="text-[11px] text-amber-700 dark:text-amber-300">
                {t(
                  "{{count}} more files omitted — click a subfolder above to narrow scope.",
                  { count: preview.files_omitted },
                )}
              </p>
            )}

            {/* Live Batch Progress */}
            {importing && batchProgress && (
              <div className="space-y-1.5 rounded-md border border-[var(--primary)]/30 bg-[var(--primary)]/5 p-2.5">
                <div className="flex flex-wrap items-center justify-between gap-2 text-[11.5px]">
                  <span className="inline-flex items-center gap-1.5 font-medium text-[var(--foreground)]">
                    <Loader2 className="h-3.5 w-3.5 animate-spin text-[var(--primary)]" />
                    {t(
                      "Batch {{current}}/{{total}} · Imported {{imported}} file(s) ({{size}})",
                      {
                        current: batchProgress.currentBatch,
                        total: batchProgress.totalBatches,
                        imported: batchProgress.importedFiles,
                        size: formatBytesClient(batchProgress.downloadedBytes),
                      },
                    )}
                  </span>
                  {batchProgress.totalBatches > 1 && (
                    <button
                      type="button"
                      disabled={pausing}
                      onClick={() => {
                        pauseRequestedRef.current = true;
                        setPausing(true);
                      }}
                      className="inline-flex items-center gap-1 rounded border border-[var(--border)] bg-[var(--background)] px-2 py-0.5 text-[11px] font-medium text-[var(--foreground)] hover:bg-[var(--muted)] disabled:opacity-60"
                    >
                      <Pause className="h-3 w-3" />
                      {pausing
                        ? t("Pausing after current batch…")
                        : t("Pause after batch")}
                    </button>
                  )}
                </div>
                <div className="h-1.5 w-full overflow-hidden rounded-full bg-[var(--muted)]">
                  <div
                    className="h-full rounded-full bg-[var(--primary)] transition-all"
                    style={{
                      width: `${Math.max(
                        8,
                        Math.round(
                          (batchProgress.currentBatch /
                            Math.max(1, batchProgress.totalBatches)) *
                            100,
                        ),
                      )}%`,
                    }}
                  />
                </div>
              </div>
            )}
          </div>

          {/* Sticky Bottom Action Bar */}
          <div className="flex flex-wrap items-center justify-between gap-3 border-t border-[var(--border)] bg-[var(--card)] px-3 py-2.5">
            <div className="flex flex-wrap items-center gap-3 text-[11.5px]">
              <div className="space-y-0.5">
                <div className="font-medium text-[var(--foreground)]">
                  {selectedFileObjs.length > 0
                    ? t("Selected {{count}} file(s) ({{size}})", {
                        count: selectedFileObjs.length,
                        size: formatBytesClient(selectedTotalBytes),
                      })
                    : t("Pending {{count}} ({{size}})", {
                        count: preview.pending_files,
                        size: preview.pending_size_human,
                      })}
                </div>
                {plannedSelectedBatches.length > 1 && (
                  <div className="text-[10.5px] text-amber-700 dark:text-amber-300">
                    {t("Will split into {{batches}} sequential batches", {
                      batches: plannedSelectedBatches.length,
                    })}
                  </div>
                )}
              </div>
              <label className="inline-flex items-center gap-1.5 text-[11px] text-[var(--muted-foreground)]">
                <span>{t("Batch size")}</span>
                <select
                  value={batchSize}
                  disabled={importing}
                  onChange={(e) => setBatchSize(Number(e.target.value))}
                  className="rounded border border-[var(--border)] bg-[var(--background)] px-1.5 py-0.5 text-[11px] text-[var(--foreground)] outline-none"
                >
                  {BATCH_SIZE_OPTIONS.map((n) => (
                    <option key={n} value={n}>
                      {n}
                    </option>
                  ))}
                </select>
              </label>
            </div>

            <div className="flex flex-wrap items-center gap-2">
              {preview.pending_files > 0 && (
                <button
                  type="button"
                  disabled={importing || previewLoading}
                  onClick={() => void handleImportNextBatch()}
                  className="inline-flex items-center gap-1.5 rounded-md border border-[var(--border)] bg-[var(--background)] px-2.5 py-1.5 text-[12px] font-medium text-[var(--foreground)] transition-colors hover:bg-[var(--muted)] disabled:opacity-50"
                >
                  <Layers className="h-3.5 w-3.5" />
                  {t("Import next batch")}
                </button>
              )}
              <button
                type="button"
                disabled={
                  importing || previewLoading || selectedFileObjs.length === 0
                }
                onClick={() => void handleImportSelected()}
                className="inline-flex items-center gap-1.5 rounded-md bg-[var(--primary)] px-3 py-1.5 text-[12px] font-medium text-[var(--primary-foreground)] transition-opacity hover:opacity-90 disabled:opacity-50"
              >
                {importing ? (
                  <Loader2 className="h-3.5 w-3.5 animate-spin" />
                ) : (
                  <Download className="h-3.5 w-3.5" />
                )}
                {importing
                  ? t("Importing…")
                  : t("Import selected ({{count}})", {
                      count: selectedFileObjs.length,
                    })}
              </button>
            </div>
          </div>
        </div>
      )}

      {/* Source list */}
      {sources.length === 0 ? (
        <div className="rounded-lg border border-dashed border-[var(--border)] py-8 text-center">
          <Github className="mx-auto mb-2 h-6 w-6 text-[var(--muted-foreground)]" />
          <p className="text-[12px] text-[var(--muted-foreground)]">
            {t('No GitHub sources yet. Click "Add source" to track a repo.')}
          </p>
        </div>
      ) : (
        <div className="space-y-2">
          {sources.map((src) => (
            <SourceCard
              key={src.id}
              source={src}
              active={previewSourceId === src.id}
              disabled={importing || previewLoading}
              onBrowse={() => void handleOpenSourceBrowser(src)}
              onRemove={() => void handleRemove(src.id)}
            />
          ))}
        </div>
      )}
    </div>
  );
}

function SourceCard({
  source,
  active,
  disabled,
  onBrowse,
  onRemove,
}: {
  source: GitHubSource;
  active: boolean;
  disabled: boolean;
  onBrowse: () => void;
  onRemove: () => void;
}) {
  const { t } = useTranslation();

  const statusColor =
    source.last_sync_status === "success"
      ? "text-emerald-600 dark:text-emerald-400"
      : source.last_sync_status === "error"
        ? "text-red-600 dark:text-red-400"
        : "text-[var(--muted-foreground)]";

  const lastSync = formatKnowledgeTimestamp(source.last_synced_at);
  const totalMatched = source.total_matched_files ?? 0;
  const pendingCount = source.pending_files ?? 0;

  return (
    <div
      className={`flex items-start justify-between gap-3 rounded-lg border p-3 transition-colors ${
        active
          ? "border-[var(--primary)]/60 bg-[var(--primary)]/[0.03]"
          : "border-[var(--border)] bg-[var(--background)]"
      }`}
    >
      <div className="min-w-0 flex-1">
        <div className="flex items-center gap-2">
          <Github className="h-3.5 w-3.5 shrink-0 text-[var(--muted-foreground)]" />
          <span className="truncate text-[12.5px] font-medium text-[var(--foreground)]">
            {source.repo}
          </span>
          <span className="shrink-0 text-[10.5px] text-[var(--muted-foreground)]">
            @{source.branch}
          </span>
        </div>
        <div className="mt-1 flex flex-wrap gap-x-3 gap-y-0.5 text-[11px] text-[var(--muted-foreground)]">
          <span>
            {t("Path")}: <code className="font-mono">{source.path || "/"}</code>
          </span>
          <span>
            {t("Glob")}: <code className="font-mono">{source.glob}</code>
          </span>
          <span className={statusColor}>
            {t("Status")}: {source.last_sync_status}
          </span>
          {totalMatched > 0 ? (
            <span>
              {t("Progress")}: {source.files_synced}/{totalMatched}
              {pendingCount > 0 ? ` (${t("Pending")} ${pendingCount})` : ""}
            </span>
          ) : (
            source.files_synced > 0 && (
              <span>
                {t("Files")}: {source.files_synced}
              </span>
            )
          )}
          {lastSync && (
            <span>
              {t("Synced")}: {lastSync}
            </span>
          )}
        </div>
        {source.last_sync_error && (
          <p className="mt-1 text-[11px] text-red-600 dark:text-red-400">
            {source.last_sync_error}
          </p>
        )}
      </div>
      <div className="flex shrink-0 items-center gap-1">
        <button
          type="button"
          disabled={disabled}
          onClick={onBrowse}
          className="inline-flex items-center gap-1 rounded-md border border-[var(--border)] bg-[var(--card)] px-2 py-1 text-[11.5px] font-medium text-[var(--foreground)] transition-colors hover:bg-[var(--muted)] disabled:opacity-50"
        >
          <FolderOpen className="h-3.5 w-3.5 text-[var(--primary)]" />
          <span className="hidden sm:inline">{t("Browse & import")}</span>
        </button>
        <Tooltip label={t("Remove source")} side="top">
          <button
            type="button"
            disabled={disabled}
            onClick={onRemove}
            aria-label={t("Remove source")}
            className="rounded-md p-1.5 text-[var(--muted-foreground)] transition-colors hover:bg-[var(--muted)] hover:text-red-600 disabled:opacity-50"
          >
            <Trash2 className="h-3.5 w-3.5" />
          </button>
        </Tooltip>
      </div>
    </div>
  );
}

function FormField({
  label,
  help,
  children,
}: {
  label: string;
  help?: string;
  children: React.ReactNode;
}) {
  return (
    <label className="block">
      <span className="mb-1 block text-[11px] font-medium text-[var(--muted-foreground)]">
        {label}
      </span>
      {children}
      {help && (
        <span className="mt-0.5 block text-[10px] text-[var(--muted-foreground)]">
          {help}
        </span>
      )}
    </label>
  );
}
