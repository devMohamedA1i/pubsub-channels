export interface ChannelMessage<T = unknown> {
  topic: string;
  payload: T;
  seq: number;
  retained?: boolean;
}

type Handler<T = unknown> = (message: ChannelMessage<T>) => void;

interface Subscription<T = unknown> {
  pattern: string;
  handler: Handler<T>;
}

export function topicMatches(pattern: string, topic: string): boolean {
  const patternParts = pattern.split('.');
  const topicParts = topic.split('.');
  for (let i = 0; i < patternParts.length; i++) {
    const part = patternParts[i]!;
    if (part === '#') return true;
    if (i >= topicParts.length) return false;
    if (part !== '+' && part !== topicParts[i]) return false;
  }
  return patternParts.length === topicParts.length;
}

export class PubSubBroker {
  private subscriptions: Array<Subscription<never>> = [];
  private retained = new Map<string, ChannelMessage>();
  private ring: ChannelMessage[] = [];
  private seq = 0;

  constructor(private ringCapacity = 1000) {}

  subscribe<T = unknown>(pattern: string, handler: Handler<T>, opts: { replayRetained?: boolean } = {}): () => void {
    const sub: Subscription = { pattern, handler: handler as Handler };
    this.subscriptions.push(sub);
    if (opts.replayRetained) {
      for (const message of this.retained.values()) {
        if (topicMatches(pattern, message.topic)) {
          (handler as Handler)({ ...message, retained: true });
        }
      }
    }
    return () => {
      this.subscriptions = this.subscriptions.filter((s) => s !== sub);
    };
  }

  publish<T = unknown>(topic: string, payload: T, opts: { retain?: boolean } = {}): number {
    this.seq += 1;
    const message: ChannelMessage<T> = { topic, payload, seq: this.seq };
    this.ring.push(message as ChannelMessage);
    while (this.ring.length > this.ringCapacity) this.ring.shift();
    if (opts.retain) this.retained.set(topic, message as ChannelMessage);
    let delivered = 0;
    for (const sub of this.subscriptions) {
      if (topicMatches(sub.pattern, topic)) {
        (sub.handler as Handler<T>)(message);
        delivered += 1;
      }
    }
    return delivered;
  }

  replaySince(seq: number, pattern?: string): ChannelMessage[] {
    return this.ring
      .filter((m) => m.seq > seq)
      .filter((m) => (pattern ? topicMatches(pattern, m.topic) : true))
      .map((m) => ({ ...m }));
  }

  retainedFor(topic: string): ChannelMessage | undefined {
    const message = this.retained.get(topic);
    return message ? { ...message } : undefined;
  }

  clearRetained(topic: string): boolean {
    return this.retained.delete(topic);
  }
}
