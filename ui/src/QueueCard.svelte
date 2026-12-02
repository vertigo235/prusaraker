<!--
  One line on the printer card in the listing: the queue's current state.
-->
<script lang="ts">
  import { currentHost } from './host';
  import { readQueue, type QueueStatus } from './queue';

  let { deviceId }: { deviceId: string } = $props();

  const host = currentHost();
  const t = host.t;

  let status = $state<QueueStatus | undefined>(undefined);
  let unavailable = $state(false);

  const load = async () => {
    try {
      status = await readQueue(deviceId);
      unavailable = false;
    } catch {
      status = undefined;
      unavailable = true;
    }
  };

  void load();
  const timer = setInterval(() => { void load(); }, 10000);
  $effect(() => () => clearInterval(timer));

  const waiting = $derived(status?.jobs.filter((job) => job.status === 'queued').length ?? 0);
  const failed = $derived(status?.jobs.filter((job) => job.status === 'failed').length ?? 0);
  const processing = $derived(status?.jobs.some((job) => job.status === 'processing') ?? false);
  const line = $derived.by(() => {
    if (unavailable && status === undefined) return t('card.unavailable');
    if (status === undefined) return t('card.loading');
    if (status.recovery_required || (status.blocked && failed > 0)) return t('card.blocked');
    if (processing) return t('card.processing');
    if (waiting > 0) return `${String(waiting)} ${waiting === 1 ? t('card.waitingOne') : t('card.waitingOthers')}`;
    if (failed > 0) return t('card.failed');
    return t('card.empty');
  });
</script>

<span class="queue-card">{line}</span>

<style>
  .queue-card { font-size: 0.8rem; color: #374151; }
</style>
