# rt-pubsub-channels

Hierarchical topic pub/sub broker supporting `+`/`#` wildcards, retained messages, and replayable ring buffers. A TypeScript package for realtime sync, state machines, and presence that runs locally, with a test suite designed to pass completely offline.

## Problem

Realtime topics nest (`sensors.kitchen.temp`) and late joiners need retained values. This broker routes by MQTT-style wildcards and replays recent history on demand.

## Quickstart

1. Install:

```bash
npm install
```

2. Use it:

```ts
import { PubSubBroker } from 'rt-pubsub-channels';

const broker = new PubSubBroker();
broker.subscribe('sensors.#', (msg) => console.log(msg));
broker.publish('sensors.kitchen.temp', 21, { retain: true });
```

3. Run checks:

```bash
npm run lint && npm test && npm run build
```

## Architecture

Patterns split on `.`: `+` matches one level, `#` matches the rest (including none). Every publish takes a broker-wide sequence into a bounded ring; retained topics replay to new subscribers on request.

## Usage

```ts
import { PubSubBroker } from 'rt-pubsub-channels';

const history = broker.replaySince(42, 'sensors.#');
```

## License

Apache-2.0. See [LICENSE](LICENSE).
