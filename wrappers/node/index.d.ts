export class SidKafkaError extends Error {}

export interface KafkaMessage {
  topic: string;
  partition: number;
  offset: number;
  value: Buffer;
}

export interface BrokerMetadata {
  id: number;
  host: string;
  port: number;
}

export interface PartitionMetadata {
  id: number;
  leader_id: number;
  high_watermark: number;
  replicas: number[];
}

export interface ClusterMetadata {
  brokers: BrokerMetadata[];
  topics: Record<string, PartitionMetadata[]>;
}

export class SidKafka {
  namespace: string;
  static connect(uri?: string): Promise<SidKafka>;
  apiVersions(): Promise<{ minVersion: number; maxVersion: number; authRequired: boolean }>;
  metadata(): Promise<ClusterMetadata>;
  createTopic(topic: string, partitions?: number, replicationFactor?: number): Promise<boolean>;
  produce(topic: string, value: Buffer | string, partition?: number): Promise<number>;
  produceBatch(topic: string, values: Array<Buffer | string>, partition?: number): Promise<number>;
  fetch(topic: string, partition?: number, offset?: number, maxBytes?: number): Promise<KafkaMessage[]>;
  joinGroup(group: string, memberId: string, topic: string): Promise<number[]>;
  leaveGroup(group: string, memberId: string): Promise<boolean>;
  commitOffset(group: string, topic: string, partition: number, offset: number): Promise<boolean>;
  fetchOffset(group: string, topic: string, partition?: number): Promise<number>;
  consume(topic: string, opts?: { partition?: number; offset?: number; pollIntervalMs?: number }): AsyncGenerator<KafkaMessage>;
  close(): void;
}
