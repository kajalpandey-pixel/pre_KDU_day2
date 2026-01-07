import java.util.Deque;
import java.util.LinkedList;

public class ProducerConsumer {

    public class MessageQueue {
        private final Deque<String> messages = new LinkedList<>();

        public synchronized void put(String message) {
            messages.addLast(message);
            notifyAll();
        }

        public synchronized String take() throws InterruptedException {
            while (messages.isEmpty()) {
                wait();
            }
            return messages.removeFirst();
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

    public static void main(String[] args) throws InterruptedException {
        ProducerConsumer pc = new ProducerConsumer();
        MessageQueue queue = pc.new MessageQueue();

        Thread[] threads = new Thread[6];

        threads[0] = new Thread(pc.new MessageSender(queue, "Sender-1"));
        threads[1] = new Thread(pc.new MessageSender(queue, "Sender-2"));
        threads[2] = new Thread(pc.new MessageSender(queue, "Sender-3"));

        threads[3] = new Thread(pc.new MessageReceiver(queue, "Receiver-1"));
        threads[4] = new Thread(pc.new MessageReceiver(queue, "Receiver-2"));
        threads[5] = new Thread(pc.new MessageReceiver(queue, "Receiver-3"));

        for (Thread t : threads) t.start();
        for (Thread t : threads) t.join();
    }
}
