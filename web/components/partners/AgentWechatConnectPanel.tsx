"use client";

import { useCallback, useEffect, useRef, useState } from "react";
import { CheckCircle2, Loader2, QrCode, RefreshCw, Wifi, WifiOff } from "lucide-react";
import { apiFetch, apiUrl } from "@/lib/api";

interface HubStatus {
  reachable: boolean;
  hub_url: string;
  account_id: string;
  connected: boolean;
  authentication: string;
  connection: string;
  error?: string | null;
}

interface LoginOp {
  operation_id: string;
  account_id: string;
  state: string;
  qr_available: boolean;
}

export default function AgentWechatConnectPanel({
  partnerId,
  onConnected,
}: {
  partnerId: string;
  onConnected?: () => void;
}) {
  const [status, setStatus] = useState<HubStatus | null>(null);
  const [checking, setChecking] = useState(false);
  const [loginOp, setLoginOp] = useState<LoginOp | null>(null);
  const [qrBlobUrl, setQrBlobUrl] = useState<string>("");
  const [loginBusy, setLoginBusy] = useState(false);
  const [error, setError] = useState<string>("");
  const opRef = useRef<string>("");

  const clearQr = useCallback(() => {
    setQrBlobUrl((prev) => {
      if (prev) URL.revokeObjectURL(prev);
      return "";
    });
  }, []);

  useEffect(() => {
    return () => {
      clearQr();
    };
  }, [clearQr]);

  const checkStatus = useCallback(async () => {
    setChecking(true);
    setError("");
    try {
      const res = await apiFetch(
        apiUrl(`/api/partners/${partnerId}/channels/agent-wechat/status`),
      );
      const data = (await res.json()) as HubStatus & { detail?: string };
      if (!res.ok) {
        setError(data.detail ?? `HTTP ${res.status}`);
        return;
      }
      setStatus(data);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setChecking(false);
    }
  }, [partnerId]);

  const fetchQrImage = useCallback(
    async (opId: string) => {
      try {
        const res = await apiFetch(
          apiUrl(
            `/api/partners/${partnerId}/channels/agent-wechat/login/${encodeURIComponent(opId)}/qr`,
          ),
        );
        if (!res.ok) return;
        const blob = await res.blob();
        const url = URL.createObjectURL(blob);
        setQrBlobUrl((prev) => {
          if (prev) URL.revokeObjectURL(prev);
          return url;
        });
      } catch {
        // QR may not be ready until state transitions to awaiting_scan.
      }
    },
    [partnerId],
  );

  const startQrLogin = useCallback(async () => {
    setLoginBusy(true);
    setError("");
    clearQr();
    try {
      const res = await apiFetch(
        apiUrl(`/api/partners/${partnerId}/channels/agent-wechat/login`),
        {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ force_qr: true }),
        },
      );
      const data = (await res.json()) as LoginOp & { detail?: string };
      if (!res.ok) {
        setError(data.detail ?? `HTTP ${res.status}`);
        return;
      }
      opRef.current = data.operation_id;
      setLoginOp(data);
      if (data.qr_available) {
        void fetchQrImage(data.operation_id);
      }
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setLoginBusy(false);
    }
  }, [partnerId, clearQr, fetchQrImage]);

  const loginSettled =
    !loginOp ||
    ["succeeded", "failed", "cancelled"].includes(loginOp.state.toLowerCase());

  useEffect(() => {
    if (!loginOp || loginSettled) return;
    let cancelled = false;
    const timer = setTimeout(async () => {
      try {
        const res = await apiFetch(
          apiUrl(
            `/api/partners/${partnerId}/channels/agent-wechat/login/${encodeURIComponent(opRef.current)}`,
          ),
        );
        if (!res.ok || cancelled) return;
        const next = (await res.json()) as LoginOp;
        if (cancelled || next.operation_id !== opRef.current) return;
        setLoginOp(next);
        if (next.qr_available && !qrBlobUrl) {
          void fetchQrImage(next.operation_id);
        }
        if (next.state === "succeeded") {
          clearQr();
          void checkStatus();
          onConnected?.();
        }
      } catch {
        // Ignore transient poll errors while waiting for scan.
      }
    }, 2000);
    return () => {
      cancelled = true;
      clearTimeout(timer);
    };
  }, [
    loginOp,
    loginSettled,
    partnerId,
    qrBlobUrl,
    fetchQrImage,
    clearQr,
    checkStatus,
    onConnected,
  ]);

  return (
    <div className="space-y-2.5 rounded-lg border border-[var(--border)] bg-[var(--card)] p-3">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex items-center gap-2 text-[12px] font-medium text-[var(--foreground)]">
          {status?.connected ? (
            <Wifi className="h-3.5 w-3.5 text-emerald-500" aria-hidden />
          ) : (
            <WifiOff className="h-3.5 w-3.5 text-[var(--muted-foreground)]" aria-hidden />
          )}
          <span>Agent WeChat Sidecar (`wx serve`)</span>
        </div>
        <div className="flex items-center gap-2">
          <button
            type="button"
            onClick={() => void checkStatus()}
            disabled={checking}
            className="inline-flex items-center gap-1.5 rounded-lg border border-[var(--border)] px-2.5 py-1 text-[11px] font-medium text-[var(--muted-foreground)] transition-colors hover:border-[var(--ring)] hover:text-[var(--foreground)] disabled:opacity-40"
          >
            {checking ? (
              <Loader2 className="h-3 w-3 animate-spin" aria-hidden />
            ) : (
              <RefreshCw className="h-3 w-3" aria-hidden />
            )}
            检测本地连接
          </button>
          <button
            type="button"
            onClick={() => void startQrLogin()}
            disabled={loginBusy}
            className="inline-flex items-center gap-1.5 rounded-lg border border-[var(--border)] px-2.5 py-1 text-[11px] font-medium text-[var(--muted-foreground)] transition-colors hover:border-[var(--ring)] hover:text-[var(--foreground)] disabled:opacity-40"
          >
            {loginBusy ? (
              <Loader2 className="h-3 w-3 animate-spin" aria-hidden />
            ) : (
              <QrCode className="h-3 w-3" aria-hidden />
            )}
            扫码登录 / 续登
          </button>
        </div>
      </div>

      <p className="text-[11px] text-[var(--muted-foreground)]">
        建议本机先运行 <code>wx serve</code>（默认 <code>http://127.0.0.1:6174</code>），使用独立微信小号登录并签发仅含{" "}
        <code>read / send / media</code>（可选 <code>login</code>，勿含 <code>admin</code>）的最小权限 Token；修改配置后请先点击右上角 Save 再检测连接。
      </p>

      {status && (
        <div
          className={`rounded-md border px-2.5 py-2 text-[11px] ${
            status.connected
              ? "border-emerald-500/40 bg-emerald-500/10 text-emerald-700 dark:text-emerald-300"
              : "border-amber-500/40 bg-amber-500/10 text-amber-700 dark:text-amber-300"
          }`}
        >
          <div className="flex flex-wrap items-center gap-2">
            {status.connected && <CheckCircle2 className="h-3.5 w-3.5" aria-hidden />}
            <span>
              Hub: <code>{status.hub_url}</code>
            </span>
            {status.account_id && (
              <span>
                账号: <code>{status.account_id}</code>
              </span>
            )}
            <span>
              状态: <code>{status.authentication}</code> / <code>{status.connection}</code>
            </span>
          </div>
          {status.error && <p className="mt-1 font-mono opacity-90">{status.error}</p>}
        </div>
      )}

      {error && (
        <div className="rounded-md border border-red-500/40 bg-red-500/10 px-2.5 py-1.5 text-[11px] text-red-700 dark:text-red-300">
          {error}
        </div>
      )}

      {loginOp && (
        <div className="flex flex-col items-start gap-2 rounded-md border border-[var(--border)] p-2.5 text-[11px]">
          <div className="text-[var(--muted-foreground)]">
            登录任务 <code>{loginOp.operation_id}</code> 状态：
            <strong className="ml-1 text-[var(--foreground)]">{loginOp.state}</strong>
          </div>
          {qrBlobUrl && (
            // eslint-disable-next-line @next/next/no-img-element
            <img
              src={qrBlobUrl}
              alt="Agent WeChat QR Login"
              className="h-44 w-44 rounded-md border border-[var(--border)] bg-white p-1"
            />
          )}
        </div>
      )}
    </div>
  );
}
