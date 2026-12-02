// The bundle's entry. The app imports this file and calls what it default
// exports, handing it the one object a module receives.
import { defineModule } from '@prusa/connect-ui/slots';

import { holdHost } from './host';
import QueueCard from './QueueCard.svelte';
import QueueTab from './QueueTab.svelte';
import './styles.css';

export default defineModule((host) => {
  holdHost(host);
  host.register.deviceTab('upload-queue', QueueTab);
  host.register.deviceCard('upload-queue', QueueCard);
});
