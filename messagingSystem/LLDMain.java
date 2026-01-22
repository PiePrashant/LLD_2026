
import java.util.ArrayDeque;
import java.util.Map;
import java.util.Queue;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;



class Message {
    private final String id;
    private final String payload;
    volatile long lastDeliveredAt;
    Message(String id, String payload) {
        this.payload = payload;
        this.id = id;
    }

    public String getPayload() {
        return payload;
    }

    public String getId() {
        return id;
    }

    public void setLastDeliveredAt(long lastDeliveredAt) {
        this.lastDeliveredAt = lastDeliveredAt;
    }

    public long getLastDeliveredAt() {
        return lastDeliveredAt;
    }
}


// Queue Storage interface

interface MessageStore {
    void put(Message message) throws InterruptedException;
    Message take() throws InterruptedException;
}


// in mem blocaking queue imple

class InMemeoryMessageStore implements  MessageStore{
    private final Queue<Message> messages = new ArrayDeque<>();
    private final int capacity;
    private final Lock lock = new ReentrantLock();
    private final Condition notFull = lock.newCondition();
    private final Condition notEmpty = lock.newCondition();

    public InMemeoryMessageStore(int capacity) {
        this.capacity = capacity;
    }

    @Override
    public void put(Message message) throws InterruptedException {
        lock.lock();
        try {
            while (messages.size() == capacity) {
                notFull.await();
            }
            messages.add(message);
            notEmpty.signal();
            System.out.println("signaled notEmpty after putting message: " + message.getPayload());
        } finally {
            lock.unlock();
        }
    }

     @Override
    public Message take() throws InterruptedException {
        lock.lock();
        try {
            while (messages.isEmpty()) {
               notEmpty.await();                
            }
            notFull.signal();
             System.out.println("signaled notFull after putting message: " + messages.peek().getPayload());
            return messages.poll();
        }finally {
            lock.unlock();
        }
    }
    
}

// broker (delivery semantics) 

class MessageBroker {
    private final MessageStore messageStore;
    private final Map<String, Message> inflight;
    private final long visibilityTimeoutMs = 5000;


    MessageBroker(MessageStore messageStore) {
        this.messageStore = messageStore;
        inflight = new ConcurrentHashMap<>();
    }

    public void publish(Message message) throws InterruptedException{
        messageStore.put(message);
    }

    public Message consumeAtMostOnce() throws InterruptedException {
        return messageStore.take(); // removed before processing
    }

    public Message consumeAtLeastOnce() throws InterruptedException {

        Message message =  messageStore.take();
        message.lastDeliveredAt = System.currentTimeMillis();
        inflight.put(message.getId(), message);
        return message;
    }
    

    public void ack(Message message) {
        inflight.remove(message.getId());
    }
    
    public void requeue(Message message) throws InterruptedException {
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
        scheduler.scheduleAtFixedRate(() -> {
            long now = System.currentTimeMillis();
            for (Message msg : inflight.values()) {
                if (now - msg.lastDeliveredAt > visibilityTimeoutMs) {
                    inflight.remove(msg.getId());
                    try {
                        messageStore.put(msg); // requeue
                    } catch (InterruptedException ignored) {}
                }
            }
        }, 5, 5, TimeUnit.SECONDS);
    }

}


// produce
class Producer {
    private final MessageBroker messageBroker;
   

    public Producer(MessageBroker messageBroker) {
        this.messageBroker = messageBroker;
    }
    
    public void handleApiRequest(String payload) throws InterruptedException {
        Message msg = new Message(UUID.randomUUID().toString(), payload);
        messageBroker.publish(msg);
        System.out.println(Thread.currentThread().getName() + " Produced: " + payload);
    }
}

class Consumer implements Runnable {

    private final MessageBroker broker;
     public static int MAX_LOCAL_RETRIES = 3;

    public Consumer(MessageBroker broker) {
        this.broker = broker;
    }

    @Override
    public void run() {
        try {
            while (!Thread.currentThread().isInterrupted()) {
                    Message msg = broker.consumeAtLeastOnce();
                    // Extraction: Delegate the "How to process" to a helper
                    if (handleWithRetry(msg)) {
                        broker.ack(msg);
                    } else {
                        broker.requeue(msg);
                    }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
             System.out.println("Shutdown signal received.");
        }
    }

    private boolean handleWithRetry(Message msg) throws InterruptedException {
        int attempts = 0;
        while (attempts < MAX_LOCAL_RETRIES) {
            try {
                process(msg);
                Thread.currentThread().sleep(10000); // Simulate processing time
                return true; // Success!
            } catch (Exception e) {
                attempts++;
                System.err.println("Attempt " + attempts + " failed for: " + msg.getPayload());
                
                if (attempts < MAX_LOCAL_RETRIES) {
                    // Backoff: wait longer each time (Exponential Backoff)
                    Thread.sleep(attempts * 1000L); 
                }
            }
        }
        return false; // All local attempts failed
    }

    private void process(Message msg) {
        System.out.println(Thread.currentThread().getName()
                + " processed " + msg.getPayload());
    }
}


public class LLDMain {
    public static void main(String[] args) {

        MessageStore store = new InMemeoryMessageStore(3);
        MessageBroker broker = new MessageBroker(store);

       // Producer threadpool (API layer)
        ExecutorService producerPool = Executors.newFixedThreadPool(5);
        Producer producer = new Producer(broker);

        for (int i = 0; i < 20; i++) {
            producerPool.submit(() -> {
                try {
                    producer.handleApiRequest("data -" + String.valueOf(UUID.randomUUID())); 
                } catch (InterruptedException ignored) {}
            });
        }


         // Consumer threadpool (workers)
        ExecutorService consumerPool = Executors.newFixedThreadPool(3);
        for (int i = 0; i < 3; i++) {
            consumerPool.submit(new Consumer(broker));
        }

        consumerPool.shutdown();
        producerPool.shutdown();

        try {
            if (!consumerPool.awaitTermination(5, TimeUnit.SECONDS)) {
            consumerPool.shutdownNow(); // Force kill if necessary
            }
        } catch (InterruptedException e) {
            consumerPool.shutdownNow();
        }
    }
}
