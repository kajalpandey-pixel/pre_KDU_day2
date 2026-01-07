import java.util.concurrent.*;

class CallableExample {
    public static void main(String[] args) throws Exception {

        Callable<Integer> task = () -> {
            System.out.println("Callable is running");
            return 42;
        };

        ExecutorService executor = Executors.newSingleThreadExecutor();

        Future<Integer> future = executor.submit(task);

        Integer result = future.get();
        System.out.println("Result from Callable = " + result);

        executor.shutdown();
    }
}
