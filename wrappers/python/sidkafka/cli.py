import argparse
import sys

from .client import SidKafka, SidKafkaError


def main(argv=None):
    parser = argparse.ArgumentParser(prog="sidkafka-cli", description="CLI for SidKafka")
    parser.add_argument("--bootstrap", default="sidkafka://127.0.0.1:9092", help="Bootstrap URI or host:port")
    sub = parser.add_subparsers(dest="cmd", required=True)

    topics_p = sub.add_parser("topics", help="Manage topics")
    topics_sub = topics_p.add_subparsers(dest="topics_cmd", required=True)
    tc = topics_sub.add_parser("create", help="Create a topic")
    tc.add_argument("--topic", required=True)
    tc.add_argument("--partitions", type=int, default=1)
    tc.add_argument("--rf", type=int, default=1)
    topics_sub.add_parser("list", help="List topics")

    prod_p = sub.add_parser("produce", help="Produce messages from stdin or --message")
    prod_p.add_argument("--topic", required=True)
    prod_p.add_argument("--partition", type=int, default=0)
    prod_p.add_argument("--message", default=None)

    cons_p = sub.add_parser("consume", help="Consume messages from a topic")
    cons_p.add_argument("--topic", required=True)
    cons_p.add_argument("--partition", type=int, default=0)
    cons_p.add_argument("--group", default=None)
    cons_p.add_argument("--from-beginning", action="store_true")
    cons_p.add_argument("--once", action="store_true", help="Fetch available messages once and exit")

    args = parser.parse_args(argv)

    try:
        with SidKafka.connect(args.bootstrap) as mq:
            if args.cmd == "topics":
                if args.topics_cmd == "create":
                    mq.create_topic(args.topic, partitions=args.partitions, replication_factor=args.rf)
                    print(f"Created topic '{args.topic}' (partitions={args.partitions})")
                elif args.topics_cmd == "list":
                    meta = mq.metadata()
                    for name, parts in meta["topics"].items():
                        print(f"{name}\tpartitions={len(parts)}")
            elif args.cmd == "produce":
                if args.message is not None:
                    off = mq.produce(args.topic, args.message, partition=args.partition)
                    print(f"offset={off}")
                else:
                    for line in sys.stdin:
                        msg = line.rstrip("\r\n")
                        if msg:
                            off = mq.produce(args.topic, msg, partition=args.partition)
                            print(f"offset={off}")
            elif args.cmd == "consume":
                if args.once:
                    offset = 0 if args.from_beginning else (mq.fetch_offset(args.group, args.topic, args.partition) if args.group else 0)
                    for m in mq.fetch(args.topic, partition=args.partition, offset=offset):
                        print(f"[{m.partition}:{m.offset}] {m.value.decode('utf-8', errors='replace')}")
                else:
                    for m in mq.consume(args.topic, group=args.group, partition=args.partition, from_beginning=args.from_beginning):
                        print(f"[{m.partition}:{m.offset}] {m.value.decode('utf-8', errors='replace')}")
    except SidKafkaError as e:
        print(f"Error: {e}", file=sys.stderr)
        sys.exit(1)
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
