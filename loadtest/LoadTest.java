import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.Locale;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import com.sun.net.httpserver.HttpServer;

public class LoadTest {
    public static void main(String[] args) throws Exception {
        int clusters = args.length > 0 ? Integer.parseInt(args[0]) : 200;
        int rate = args.length > 1 ? Integer.parseInt(args[1]) : 50;
        int total = clusters * 5;

        AtomicInteger alerts = new AtomicInteger();
        AtomicLong lastAlertNanos = new AtomicLong();

        HttpServer sink = HttpServer.create(new InetSocketAddress(9100), 0);
        sink.createContext("/hook", exchange -> {
            exchange.getRequestBody().readAllBytes();
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
            alerts.incrementAndGet();
            lastAlertNanos.set(System.nanoTime());
        });
        sink.start();

        HttpClient client = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .build();
        AtomicInteger failures = new AtomicInteger();
        CountDownLatch done = new CountDownLatch(total);
        long intervalNanos = 1_000_000_000L / rate;
        long start = System.nanoTime();

        System.out.printf("Sending %d events (%d clusters x 5) at %d events/s%n",
                total, clusters, rate);

        for (int i = 0; i < total; i++) {
            long wait = start + i * intervalNanos - System.nanoTime();
            if (wait > 0) {
                Thread.sleep(wait / 1_000_000, (int) (wait % 1_000_000));
            }

            int cluster = i / 5;
            double lat = 10.0 + (cluster / 40) * 0.2;
            double lon = 100.0 + (cluster % 40) * 0.2;
            String body = String.format(Locale.ROOT,
                    "{\"type\":\"OUTAGE\",\"lat\":%.4f,\"lon\":%.4f}", lat, lon);

            HttpRequest request = HttpRequest.newBuilder(URI.create("http://localhost:8080/events"))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(body))
                    .build();

            client.sendAsync(request, HttpResponse.BodyHandlers.discarding())
                    .whenComplete((response, error) -> {
                        if (error != null || response.statusCode() != 200) {
                            failures.incrementAndGet();
                        }
                        done.countDown();
                    });
        }

        done.await();
        double sendSeconds = (System.nanoTime() - start) / 1e9;

        long deadline = System.nanoTime() + 60_000_000_000L;
        while (alerts.get() < clusters && System.nanoTime() < deadline) {
            Thread.sleep(100);
        }

        System.out.println();
        System.out.printf("HTTP failures:          %d%n", failures.get());
        System.out.printf("Send time:              %.1f s (%.0f events/s achieved)%n",
                sendSeconds, total / sendSeconds);
        System.out.printf("Alerts received:        %d of %d expected%n", alerts.get(), clusters);
        if (alerts.get() > 0) {
            double totalSeconds = (lastAlertNanos.get() - start) / 1e9;
            System.out.printf("First event to last alert: %.1f s%n", totalSeconds);
            System.out.printf("End-to-end throughput:  %.0f events/min%n",
                    total / totalSeconds * 60);
        }

        sink.stop(0);
    }
}