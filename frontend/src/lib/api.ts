import axios, { type AxiosInstance, type InternalAxiosRequestConfig } from "axios";

const baseURL =
  (typeof window !== "undefined" && (window as unknown as { __API_BASE__?: string }).__API_BASE__) ||
  import.meta.env.VITE_API_BASE_URL ||
  "http://localhost:8000";

export const TOKEN_STORAGE_KEY = "ofa_admin_token";

export function getStoredToken(): string | null {
  return localStorage.getItem(TOKEN_STORAGE_KEY);
}

export function setStoredToken(token: string | null): void {
  if (token) {
    localStorage.setItem(TOKEN_STORAGE_KEY, token);
  } else {
    localStorage.removeItem(TOKEN_STORAGE_KEY);
  }
}

export const api: AxiosInstance = axios.create({ baseURL });

api.interceptors.request.use((config: InternalAxiosRequestConfig) => {
  const token = getStoredToken();
  if (token) {
    config.headers = config.headers ?? {};
    config.headers.Authorization = `Bearer ${token}`;
  }
  return config;
});

api.interceptors.response.use(
  (response) => response,
  (error) => {
    if (error?.response?.status === 401) {
      setStoredToken(null);
      if (typeof window !== "undefined" && window.location.pathname !== "/login") {
        window.location.href = "/login";
      }
    }
    return Promise.reject(error);
  },
);

export interface ApiKeySummary {
  id: string;
  key_prefix: string;
  label: string;
  allowed_symbols: string[];
  created_at: string;
  expires_at: string | null;
  is_active: boolean;
  last_used_at: string | null;
  usage_count: number;
}

export interface ApiKeyCreateResponse {
  key: ApiKeySummary;
  plaintext_key: string;
}

export interface SystemStatus {
  pipeline_running: boolean;
  last_databento_event: string | null;
  last_compute_per_symbol: Record<string, string | null>;
  last_compute_duration_ms: Record<string, number>;
  rows_per_symbol: Record<string, number>;
  metric_rows_per_symbol: Record<string, number>;
  active_api_keys: number;
}

export interface HealthResponse {
  status: string;
  now: string;
  supported_symbols: string[];
  compute_interval_seconds: number;
  last_compute_per_symbol: Record<string, string | null>;
}

export const Auth = {
  async login(username: string, password: string): Promise<string> {
    const resp = await api.post("/admin/login", { username, password });
    return resp.data.access_token as string;
  },
};

export const ApiKeys = {
  async list(): Promise<ApiKeySummary[]> {
    const resp = await api.get("/admin/api-keys");
    return resp.data;
  },
  async create(payload: {
    label: string;
    allowed_symbols: string[];
    expires_at: string | null;
  }): Promise<ApiKeyCreateResponse> {
    const resp = await api.post("/admin/api-keys", payload);
    return resp.data;
  },
  async update(
    id: string,
    payload: Partial<{
      label: string;
      allowed_symbols: string[];
      expires_at: string | null;
      is_active: boolean;
    }>,
  ): Promise<ApiKeySummary> {
    const resp = await api.patch(`/admin/api-keys/${id}`, payload);
    return resp.data;
  },
  async remove(id: string): Promise<void> {
    await api.delete(`/admin/api-keys/${id}`);
  },
};

export const Status = {
  async health(): Promise<HealthResponse> {
    const resp = await api.get("/health");
    return resp.data;
  },
  async system(): Promise<SystemStatus> {
    const resp = await api.get("/admin/system/status");
    return resp.data;
  },
};
