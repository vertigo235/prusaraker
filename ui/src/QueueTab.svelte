<!--
  The prusaraker Queue tab: what is queued, is processing, or failed on this
  printer, plus the blocked/recovery state. Read-only, in-memory queue — a
  restart of the server leaves the tab empty, never implies otherwise.
-->
<script lang="ts">
  import { Alert, Button, Card } from '@prusa/connect-ui/primitives';

  import { currentHost } from './host';
  import { readQueue, resumeJob, discardJob, recoverQueue, type QueueStatus } from './queue';
  import { bytesOf } from './format';

  let { deviceId }: { deviceId: string } = $props();

  const host = currentHost();
  const t = host.t;

  let status = $state<QueueStatus | undefined>(undefined);
  let failed = $state(false);
  let actionError = $state("");
  let pending = $state(false);

  const load = async () => {
    try {
      status = await readQueue(deviceId);
      failed = false;
    } catch {
      status = undefined;
      failed = true;
    }
  };

  const act = async (promise: Promise<void>, description: string) => {
    if (pending) return;
    pending = true;
    actionError = "";
    try {
      await promise;
      await load();
    } catch (error) {
      actionError = description + ': ' + (error instanceof Error ? error.message : String(error));
    } finally {
      pending = false;
    }
  };

  const retry = (jobId: string) => {
    void act(resumeJob(deviceId, jobId), t('queue.retryFailed'));
  };
  const discard = (jobId: string) => {
    if (!confirm(t('queue.discardConfirm'))) return;
    void act(discardJob(deviceId, jobId), t('queue.discardFailed'));
  };
  const recover = () => {
    if (!confirm(t('queue.recoverConfirm'))) return;
    void act(recoverQueue(deviceId), t('queue.recoverFailed'));
  };

  void load();
  const timer = setInterval(() => { void load(); }, 5000);

  $effect(() => {
    return () => clearInterval(timer);
  });

  const waiting = $derived(status?.jobs.filter((job) => job.status === 'queued').length ?? 0);
  const processing = $derived(status?.jobs.filter((job) => job.status === 'processing').length ?? 0);
  const failedJobs = $derived(status?.jobs.filter((job) => job.status === 'failed').length ?? 0);
  const jobs = $derived(status?.jobs ?? []);
</script>

<div class="queue">
  <header class="queue-header">
    <h2 class="queue-title">{t('queue.tabTitle')}</h2>
    {#if status}
      <span class="queue-summary">
        {waiting} {waiting === 1 ? t('queue.waitingOne') : t('queue.waitingOthers')}
        · {processing} {processing === 1 ? t('queue.processingOne') : t('queue.processingOthers')}
        · {failedJobs} {failedJobs === 1 ? t('queue.failedOne') : t('queue.failedOthers')}
      </span>
    {/if}
  </header>

  {#if failed}
    <Alert variant="destructive">{t('queue.unavailable')}</Alert>
  {:else if status === undefined}
    <p class="queue-hint">{t('queue.loading')}</p>
  {:else}
    <p class="queue-bytes">
      {t('queue.bytes')} <span class="queue-count">{bytesOf(status.bytes)}</span> /
      <span class="queue-count">{bytesOf(status.max_bytes)}</span>
    </p>

    {#if actionError}
      <Alert variant="destructive">{actionError}</Alert>
    {/if}

    {#if status.blocked || status.recovery_required}
      <Card class="queue-blocked">
        {#if status.blocked}
          {t('queue.blocked')}
        {/if}
        {#if status.recovery_required}
          <span class="queue-blocked-detail">{t('queue.recoveryRequired')}</span>
          <Button size="sm" variant="secondary" pending={pending} onclick={recover}>{t('queue.recover')}</Button>
        {/if}
      </Card>
    {:else if status.jobs.length === 0}
      <p class="queue-empty">{t('queue.empty')}</p>
    {/if}

    {#if status.jobs.length > 0}
      <ol class="queue-list">
        {#each jobs as job (job.queue_id)}
          <li class="queue-job">
            <div class="queue-job-head">
              <span class="queue-position">#{job.position}</span>
              <span class="queue-name">{job.name}</span>
              <span class="queue-status {job.status}">{job.status}</span>
            </div>
            {#if job.error}
              <p class="queue-job-error">{job.error}</p>
            {/if}
            {#if status.blocked && job.position === 1 && job.status === 'failed'}
              <div class="queue-job-actions">
                {#if job.can_resume}
                  <Button size="sm" variant="secondary" pending={pending} onclick={() => retry(job.queue_id)}>{t('queue.retry')}</Button>
                {/if}
                <Button size="sm" variant="destructive" pending={pending} onclick={() => discard(job.queue_id)}>{t('queue.discard')}</Button>
              </div>
              {#if !job.can_resume}
                <p class="queue-discard-only">{t('queue.discardOnly')}</p>
              {/if}
            {/if}
          </li>
        {/each}
      </ol>
    {/if}
  {/if}

  <p class="queue-footnote">{t('queue.footnote')}</p>
</div>

<style>
  .queue { display: flex; flex-direction: column; gap: 12px; }
  .queue-header { display: flex; align-items: baseline; gap: 12px; flex-wrap: wrap; }
  .queue-title { margin: 0; font-size: 1.05rem; font-weight: 600; }
  .queue-summary { font-size: 0.85rem; color: var(--color-muted-foreground, #6b7280); }
  .queue-bytes { margin: 0; font-size: 0.8rem; color: var(--color-muted-foreground, #6b7280); }
  .queue-count { font-variant-numeric: tabular-nums; }
  .queue-hint, .queue-empty { margin: 0; color: var(--color-muted-foreground, #6b7280); }
  .queue-blocked { display: flex; flex-direction: column; gap: 8px; padding: 10px 12px; color: #92400e; }
  .queue-blocked-detail { color: #92400e; }
  .queue-list { list-style: none; padding: 0; margin: 0; display: flex; flex-direction: column; gap: 6px; }
  .queue-job { padding: 10px 12px; border: 1px solid var(--color-border, #e5e7eb); border-radius: 6px; display: flex; flex-direction: column; gap: 6px; }
  .queue-job-head { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
  .queue-position { font-family: ui-monospace, monospace; font-size: 0.75rem; color: #6b7280; }
  .queue-name { font-size: 0.9rem; font-weight: 500; flex: 1 1 auto; word-break: break-all; }
  .queue-status { font-size: 0.7rem; text-transform: uppercase; letter-spacing: 0.04em; padding: 2px 7px; border-radius: 999px; background: #e0e7ff; color: #3730a3; }
  .queue-status.processing { background: #dcfce7; color: #166534; }
  .queue-status.failed { background: #fee2e2; color: #991b1b; }
  .queue-job-actions { display: flex; gap: 8px; }
  .queue-discard-only { margin: 0; color: #92400e; font-size: 0.8rem; }
  .queue-job-error { margin: 0; color: #991b1b; font-size: 0.8rem; white-space: pre-wrap; word-break: break-all; }
  .queue-footnote { margin: 0; font-size: 0.75rem; color: #6b7280; }
</style>
