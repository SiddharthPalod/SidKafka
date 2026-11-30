Key Concepts to Focus On During Testing
As you test your Build Your Own Kafka implementation, pay special attention to these key Kafka concepts:

1. Topic Partitioning and Replication

Watch how a topic gets divided into partitions and how those partitions are distributed across brokers. In the logs, you’ll see statements about partition creation and leader assignment. This partitioning is what allows Kafka to scale horizontally.

2. Leader and Follower Mechanics

For each partition, observe:

How one broker becomes the leader
How followers replicate data from the leader
What happens when a leader fails and a new leader is elected
3. The Controller Role

One broker serves as the controller for the cluster. Watch how:

The controller is elected through ZooKeeper
It manages partition assignments
It handles broker failures
A new controller is elected if the current one fails
4. Message Persistence

Examine the data files on disk to understand:

The log segment structure
How messages are appended sequentially
How indices map offsets to file positions
5. Client-Broker Protocol

While testing, use tools like Wireshark to observe the network traffic between clients and brokers. This will help you understand:

The binary protocol format
Request/response patterns
How clients discover and connect to the right brokers

