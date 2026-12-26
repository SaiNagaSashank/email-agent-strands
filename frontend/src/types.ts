export interface User {
  user_id: string;
  display_name: string;
  email: string | null;
  access_token?: string;
}

export interface GmailAuthorizeResponse {
  provider: string;
  authorization_url: string;
  state: string;
  scope: string;
  expires_at: string;
}

export interface ConnectedAccount {
  account_id: string;
  user_id: string;
  provider: string;
  display_label: string;
  email: string | null;
  status:
    | "active"
    | "archiving"
    | "archived"
    | "restoring"
    | "disconnected"
    | "clearing"
    | "failed";
  retention_policy: string;
  active_memory_provider: string;
  last_connected_at: string;
  disconnected_at: string | null;
}

export interface WorkspaceSnapshot {
  snapshot_id: string;
  user_id: string;
  account_id: string;
  email: string | null;
  provider: string;
  display_label: string;
  generation: number;
  bucket: string;
  object_key: string;
  manifest_key: string;
  manifest_sha256: string;
  size_bytes: number;
  file_count: number;
  last_sync_at: string | null;
  memory_coverage: Record<string, number>;
  status: string;
  progress_stage: string | null;
  error_message: string | null;
  created_at: string;
  updated_at: string;
}

export interface WorkspaceStatus {
  user_id: string;
  active_account_id: string | null;
  pending_reset_account_id: string | null;
  generation: number;
  bedrock_gmail_authorized: boolean;
  workspace_state: string;
  operation_stage: string | null;
  operation_error: string | null;
}

export interface EmailThread {
  external_thread_id?: string;
  thread_id: string;
  account_id: string;
  provider: string;
  subject: string;
  snippet: string;
  participants: string[];
  message_count: number;
  last_message_at: string;
}

export interface EmailAttachment {
  attachment_id: string;
  email_id: string;
  filename: string;
  content_type: string;
  size_bytes: number;
}

export interface EmailMessage {
  external_message_id?: string;
  email_id: string;
  thread_id: string;
  sender: string;
  recipients: string[];
  subject: string;
  body_text: string;
  body_html?: string | null;
  snippet: string;
  is_unread: boolean;
  has_attachments: boolean;
  sent_at: string;
  attachments?: EmailAttachment[];
}

export interface EmailSyncCheckpoint {
  checkpoint_id: string;
  provider: string;
  cursor: string | null;
  stage: string;
  page_token: string | null;
  progress_percent: number;
  pending_emails: number;
  failed_count: number;
  coverage_label: string;
  status: string;
  emails_synced: number;
  sync_window_days?: number | null;
  synced_window_days?: number | null;
  memory_window_days?: number | null;
  setup_completed?: boolean;
  last_synced_at: string | null;
  paused?: boolean;
  consecutive_failures?: number;
  next_retry_at?: string | null;
  error_summary?: string | null;
}

export interface SyncSchedulerStatus {
  scheduler_running: boolean;
  paused: boolean;
  consecutive_failures: number;
  next_retry_at: string | null;
  last_error: string | null;
}

export interface BackgroundJob {
  job_id: string;
  account_id: string;
  job_type: string;
  status: string;
  progress: number;
  error_summary?: string | null;
  created_at: string;
  updated_at?: string;
}

export interface AgentSession {
  session_id: string;
  account_id: string;
  title: string;
  active_memory_provider: string;
  created_at: string;
  updated_at?: string;
}

export interface SourceReference {
  email_id: string;
  thread_id: string;
  subject: string;
  sender: string;
  sent_at: string;
  attachment_id?: string | null;
  filename?: string | null;
}

export interface SessionMessage {
  message_id: string;
  role: "user" | "assistant" | "system" | "tool";
  content: string;
  memory_provider: string | null;
  metadata?: { sources?: SourceReference[] };
  created_at: string;
}

export interface ProvidersStatusReport {
  agent: {
    provider_name: string;
    mode: string;
    healthy: boolean;
    ready: boolean;
    status: string;
    reason?: string | null;
  };
  memory: Record<
    string,
    {
      provider_name: string;
      mode: string;
      healthy: boolean;
      ready: boolean;
      status: string;
      is_mock: boolean;
      details?: Record<string, unknown>;
    }
  >;
  object_storage: {
    provider: string;
    mode: string;
    healthy: boolean;
    ready: boolean;
    status: string;
  };
  email: Record<string, { provider: string; mode: string; ready: boolean }>;
}

export interface ProviderCapability {
  provider_name: string;
  is_mock: boolean;
  supports_vector_store: boolean;
  supports_graph_store: boolean;
  supports_update?: boolean;
  supports_delete?: boolean;
  notes: string;
}

export interface MemoryItem {
  memory_id: string;
  provider_name: string;
  namespace_key: string;
  user_id: string;
  account_id: string;
  content: string;
  tags: string[];
  metadata: Record<string, unknown>;
  created_at: string;
  updated_at: string;
}

export interface SyncStatusItem {
  sync_id: string;
  source_provider: string;
  target_provider: string;
  status: string;
  updated_at: string;
}

export interface IngestionCoverageItem {
  provider_name: string;
  processed: number;
  available: number;
  pending: number;
  complete: boolean;
  next_cursor: string | null;
  is_mock: boolean;
  artifacts_stored?: number;
  failed_count?: number;
  retried_count?: number;
}
