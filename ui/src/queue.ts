import { bind } from 'prusaraker-client';

import { currentHost } from './host';

export type QueueJobStatus = 'queued' | 'processing' | 'failed';

export interface QueueJob {
  queue_id: string;
  name: string;
  status: QueueJobStatus;
  position: number;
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
