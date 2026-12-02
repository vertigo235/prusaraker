import type { ModuleHost } from '@prusa/connect-ui/slots';

// The setup runs once per page load, before any component mounts, and holds
// the host here. Components ask for it the same way always. A plain let is
// enough: the setup and the components share one page lifetime.
let current: ModuleHost | undefined;

export function holdHost(host: ModuleHost): void {
  current = host;
}

export function currentHost(): ModuleHost {
  if (!current) throw new Error('prusaraker setup has not run');
  return current;
}
