import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.locks.*;

public class Concurrency {

    public class MessageQueue {
        private final Deque<String> messages = new LinkedList<>();
        private final Lock lock = new ReentrantLock();
        private final Condition notEmpty = lock.newCondition();

        public void put(String message) {
            lock.lock();
            try {
                messages.addLast(message);
                notEmpty.signalAll();
            } finally {
                lock.unlock();
            }
        }

        public String take() throws InterruptedException {
            lock.lock();
            try {
                while (messages.isEmpty()) {
                    notEmpty.await();
                }
                return messages.removeFirst();
            } finally {
                lock.unlock();
            }
        }
    }

    public class MessageSender implements Runnable {
        private final MessageQueue queue;
        private final String senderName;

        public MessageSender(MessageQueue queue, String senderName) {
            this.queue = queue;
            this.senderName = senderName;
        }

        @Override
        public void run() {
            for (int i = 1; i <= 5; i++) {
                String msg = senderName + "-Message-" + i + "-" + System.currentTimeMillis();
                queue.put(msg);
                System.out.println("Producing: " + msg);
                try {
                    Thread.sleep(100);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
    }

    public class MessageReceiver implements Runnable {
        private final MessageQueue queue;
        private final String receiverName;

        public MessageReceiver(MessageQueue queue, String receiverName) {
            this.queue = queue;
            this.receiverName = receiverName;
        }

        @Override
        public void run() {
            for (int i = 1; i <= 5; i++) {
                try {
                    String msg = queue.take();
                    System.out.println("Consuming (" + receiverName + "): " + msg);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
    }

    private static void shutdownAndWait(ExecutorService service) {
        service.shutdown();
        try {
            if (!service.awaitTermination(10, TimeUnit.SECONDS)) {
                service.shutdownNow();
                service.awaitTermination(5, TimeUnit.SECONDS);
            }
        } catch (InterruptedException e) {
            service.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    public static void main(String[] args) {
        Concurrency pc = new Concurrency();
        MessageQueue queue = pc.new MessageQueue();

        ExecutorService senderPool = Executors.newFixedThreadPool(3);
        ExecutorService receiverPool = Executors.newFixedThreadPool(3);

        senderPool.submit(pc.new MessageSender(queue, "Sender-1"));
        senderPool.submit(pc.new MessageSender(queue, "Sender-2"));
        senderPool.submit(pc.new MessageSender(queue, "Sender-3"));

        receiverPool.submit(pc.new MessageReceiver(queue, "Receiver-1"));
        receiverPool.submit(pc.new MessageReceiver(queue, "Receiver-2"));
        receiverPool.submit(pc.new MessageReceiver(queue, "Receiver-3"));

        shutdownAndWait(senderPool);
        shutdownAndWait(receiverPool);

        System.out.println("Done");
    }
}
