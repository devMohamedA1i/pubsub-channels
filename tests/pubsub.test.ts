import { describe, expect, it } from 'vitest';
import { PubSubBroker, topicMatches } from '../src/pubsub';

describe('pubsub channels', () => {
  it('matches + and # wildcards', () => {
    expect(topicMatches('sensors.+.temp', 'sensors.kitchen.temp')).toBe(true);
    expect(topicMatches('sensors.#', 'sensors.kitchen.temp.now')).toBe(true);
    expect(topicMatches('sensors.+', 'sensors.kitchen.temp')).toBe(false);
  });

  it('retains, replays and unsubscribes', () => {
    const broker = new PubSubBroker(3);
    broker.publish('sensors.kitchen.temp', 21, { retain: true });
    const seen: number[] = [];
    const off = broker.subscribe('sensors.#', (m) => { seen.push(m.payload as number); }, { replayRetained: true });
    expect(seen).toEqual([21]);
    broker.publish('sensors.kitchen.temp', 22);
    broker.publish('sensors.hall.temp', 18);
    expect(seen).toEqual([21, 22, 18]);
    off();
    broker.publish('sensors.kitchen.temp', 23);
    expect(seen).toEqual([21, 22, 18]);
    const history = broker.replaySince(1);
    expect(history.map((m) => m.seq)).toEqual([2, 3, 4]);
  });
});
