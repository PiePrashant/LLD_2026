
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;


public class LLDPubSub {
    public static void main(String[] args) {
        Topic topic = new Topic(3);
        OffsetStore offsetStore = new OffsetStore();

        Producer producer = new Producer(topic);

        // Produce
        for (int i = 0; i < 20; i++) {
            producer.send("user-" + i, "event-" + i);
        }

        // Consumers
        Consumer c1 = new Consumer("C1", "G1", topic, offsetStore);
        Consumer c2 = new Consumer("C2", "G1", topic, offsetStore);

        ConsumerGroup group = new ConsumerGroup("G1");
        group.addConsumer(c1);
        group.addConsumer(c2);

        ExecutorService pool = Executors.newFixedThreadPool(2);
        pool.submit(c1);
        pool.submit(c2);
    }
    }   
}


class Message {
    private final String id;
    private final String payload;
    private final long offset;

    public Message(String id, String payload, long offset) {
        this.id = id;
        this.payload = payload;
        this.offset = offset;
    }

    public String getId() {
        return id;
    }

    public String getPayload() {
        return payload;
    }

    public long getOffset() {
        return offset;
    }
}

interface Partition {
    void append(String key, String value);
    List<Message> readFrom(long offset, int maxRecords);
}

class InMemoryPartition implements Partition {
    private final List<Message> log = new ArrayList<>();

    private long nextOffset = 0l;

    @Override
    public synchronized void append(String key, String value) {
        log.add(new Message(key, value, nextOffset++));
    }

    @Override
    public synchronized List<Message> readFrom(long offset, int maxRecords) {
        int start = (int) offset;
        int end = Math.min(start + maxRecords, log.size());
        return new ArrayList<>(log.subList(start, end));
    }
}


class Topic {

    private final List<Partition> partitions;

    Topic(int partitionCount) {
        partitions = new ArrayList<>();
        for (int i = 0; i < partitionCount; i++) {
            partitions.add(new InMemoryPartition());
        }
    }

    public void publish(String key, String value) {
        int partitionIndex = Math.abs(key.hashCode()) % partitions.size();
        partitions.get(partitionIndex).append(key, value);
    }

    public Partition getPartition(int index) {
        return partitions.get(index);
    }

    public int partitionCount() {
        return partitions.size();
    }
}


class OffsetStore {
    private final Map<String, Map<Integer, Long>> offsets = new ConcurrentHashMap<>();
     public long getOffset(String groupId, int partition) {
        return offsets
            .computeIfAbsent(groupId, g -> new ConcurrentHashMap<>())
            .getOrDefault(partition, 0L);
    }

    public void commit(String groupId, int partition, long offset) {
        offsets
            .computeIfAbsent(groupId, g -> new ConcurrentHashMap<>())
            .put(partition, offset);
    }
}

class Consumer implements Runnable {

    final String consumerId;
    final String groupId;
    final Topic topic;
    final OffsetStore offsetStore;

    private final Set<Integer> assignedPartitions = new HashSet<>();

    Consumer(String consumerId, String groupId, Topic topic, OffsetStore offsetStore) {
        this.consumerId = consumerId;
        this.groupId = groupId;
        this.topic = topic;
        this.offsetStore = offsetStore;
    }

    void assignPartition(int partition) {
        assignedPartitions.add(partition);
    }

    void clearAssignments() {
        assignedPartitions.clear();
    }

    @Override
    public void run() {
        while (true) {
            for (int partition : assignedPartitions) {
                long offset = offsetStore.getOffset(groupId, partition);
                List<Message> messages =
                        topic.getPartition(partition).readFrom(offset, 10);

                for (Message m : messages) {
                    process(m);
                    offsetStore.commit(groupId, partition, m.getOffset() + 1);
                }
            }
        }
    }

    private void process(Message m) {
        System.out.println(consumerId + " processed " + m.getPayload());
    }
}

class ConsumerGroup {

    private final String groupId;
    private final List<Consumer> consumers = new ArrayList<>();

    ConsumerGroup(String groupId) {
        this.groupId = groupId;
    }

    public void addConsumer(Consumer consumer) {
        consumers.add(consumer);
        rebalance();
    }

    private void rebalance() {
        // simple round-robin
        int i = 0;
        for (Consumer consumer : consumers) {
            consumer.clearAssignments();
        }

        for (int p = 0; p < consumers.get(0).topic.partitionCount(); p++) {
            consumers.get(i % consumers.size()).assignPartition(p);
            i++;
        }
    }
}

class Producer {

    private final Topic topic;

    Producer(Topic topic) {
        this.topic = topic;
    }

    public void send(String key, String value) {
        topic.publish(key, value);
    }
}

