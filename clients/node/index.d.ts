export class SidKafkaError extends Error {}

export interface KafkaMessage {
  topic: string;
  partition: number;
  offset: number;
  value: Buffer;
}

export class SidKafka {
  namespace: string;
  static connect(uri?: string): Promise<SidKafka>;
  apiVersions(): Promise<{ minVersion: number; maxVersion: number; authRequired: boolean }>;
  createTopic(topic: string, partitions?: number, replicationFactor?: number): Promise<boolean>;
  produce(topic: string, value: Buffer | string, partition?: number): Promise<number>;
  fetch(topic: string, partition?: number, offset?: number, maxBytes?: number): Promise<KafkaMessage[]>;
  consume(topic: string, opts?: { partition?: number; offset?: number; pollIntervalMs?: number }): AsyncGenerator<KafkaMessage>;
  close(): void;
}
