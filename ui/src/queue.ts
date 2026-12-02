import { bind } from 'prusaraker-client';

import { currentHost } from './host';

export type QueueJobStatus = 'queued' | 'processing' | 'failed';

export interface QueueJob {
  queue_id: string;
  name: string;
  status: QueueJobStatus;
  position: number;
  can_resume: boolean;
  error?: string | undefined;
}

export interface QueueStatus {
  recovery_required: boolean;
  blocked: boolean;
  bytes: number;
  max_bytes: number;
  jobs: QueueJob[];
}

/**
 * Reads what `GET /{printer}/server/files/queue` answered. The route is
 * read-only and performs no access check, so the person on the page reads
 * it without extra grants.
 */
export async function readQueue(printerId: string): Promise<QueueStatus> {
  const host = currentHost();
  const routes = bind(host.client);
  const response = await routes.fileQueueStatus({ path: { printer: printerId } });
  return response.result;
}

/** Resumes a failed head so the queue can progress past it. Returns nothing. */
export async function resumeJob(printerId: string, queueId: string): Promise<void> {
  const host = currentHost();
  const routes = bind(host.client);
  await routes.fileQueueResume({ path: { printer: printerId }, body: { queue_id: queueId } });
}

/** Discards a failed job and its staged source; the printer-side file is untouched. */
export async function discardJob(printerId: string, queueId: string): Promise<void> {
  const host = currentHost();
  const routes = bind(host.client);
  await routes.fileQueueDiscard({ path: { printer: printerId }, body: { queue_id: queueId } });
}

/** Clears a printer fence after the operator has inspected and confirmed the printer is idle. */
export async function recoverQueue(printerId: string): Promise<void> {
  const host = currentHost();
  const routes = bind(host.client);
  await routes.fileQueueRecover({ path: { printer: printerId }, body: { confirm_idle: true } });
}
