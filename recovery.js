export const DEFAULT_MAX_CONSECUTIVE_FAILURES = 3;
export const DEFAULT_CREDENTIAL_TIMEOUT_MS = 30_000;
export const DEFAULT_HEALTHY_AFTER_MS = 60_000;

export class RecoveryPolicy {
  constructor(options = {}) {
    this.maxConsecutiveFailures = options.maxConsecutiveFailures ?? DEFAULT_MAX_CONSECUTIVE_FAILURES;
    this.credentialTimeoutMs = options.credentialTimeoutMs ?? DEFAULT_CREDENTIAL_TIMEOUT_MS;
    this.healthyAfterMs = options.healthyAfterMs ?? DEFAULT_HEALTHY_AFTER_MS;
    this.failures = 0;
    this.connectedAt = 0;
    this.healthy = false;
    this.pendingCredentials = false;
    this.needsFreshCredentials = false;
    this.requests = 0;
  }

  canConnect() {
    if (this.pendingCredentials) return false;
    if (this.needsFreshCredentials) return false;
    return true;
  }

  needsCredentials() {
    if (this.connectedAt && Date.now() - this.connectedAt < this.healthyAfterMs) {
      this.failures += 1;
    }
    this.connectedAt = 0;
    this.healthy = false;
    this.needsFreshCredentials = true;
    this.pendingCredentials = true;
    this.requests += 1;
    return this.requests;
  }

  shouldGiveUp() {
    return this.failures > this.maxConsecutiveFailures;
  }

  credentialsReceived() {
    this.pendingCredentials = false;
    this.needsFreshCredentials = false;
    return this.failures;
  }

  connectFailed() {
    this.connectedAt = 0;
    this.healthy = false;
    this.failures += 1;
    return this.failures > this.maxConsecutiveFailures;
  }

  connected(now = Date.now()) {
    this.connectedAt = now;
    this.healthy = false;
  }

  markHealthy(now = Date.now()) {
    if (!this.connectedAt) return false;
    if (now - this.connectedAt < this.healthyAfterMs) return false;
    this.healthy = true;
    this.failures = 0;
    return true;
  }

  get isHealthy() {
    return this.healthy;
  }

  get failureCount() {
    return this.failures;
  }
}

export function isLivekitTokenExpired(token, now = Date.now(), skewMs = 5_000) {
  if (!token || typeof token !== "string") return true;
  const parts = token.split(".");
  if (parts.length < 2) return false;
  try {
    const payload = JSON.parse(Buffer.from(parts[1], "base64url").toString("utf8"));
    if (typeof payload.exp !== "number") return false;
    return payload.exp * 1000 <= now + skewMs;
  } catch {
    return false;
  }
}