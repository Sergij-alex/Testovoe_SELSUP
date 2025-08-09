package org.example.crpt;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;


public class CrptApi {

    private static final String API_URL = "https://ismp.crpt.ru/api/v3/lk/documents/create";

    private final HttpClient httpClient;
    private final ObjectMapper jsonMapper;
    private final RateLimiter rateLimiter;

    public CrptApi(TimeUnit timeUnit, int requestLimit) {
        this.httpClient = HttpClient.newBuilder().build();
        this.jsonMapper = new ObjectMapper();
        this.jsonMapper.enable(SerializationFeature.INDENT_OUTPUT);
        this.rateLimiter = new SlidingWindowRateLimiter(timeUnit, requestLimit);
    }

    public void createDocument(Document document, String signature) throws InterruptedException, IOException {
        rateLimiter.acquire();

        try {
            String requestBody = jsonMapper.writeValueAsString(document);

            String authToken = "dummy-token-for-testing"; // ЗАГЛУШКА

            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(API_URL))
                    .header("Content-Type", "application/json")
                    .header("Authorization", "Bearer " + authToken)
                    .header("Signature", signature)
                    .POST(HttpRequest.BodyPublishers.ofString(requestBody))
                    .build();

            System.out.printf("Поток %s получил разрешение и отправляет запрос...%n", Thread.currentThread().getName());

            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());

            if (response.statusCode() == 200) {
                System.out.printf("Запрос от потока %s успешно выполнен. Ответ: %s%n", Thread.currentThread().getName(), response.body());
            } else {
                String errorMessage = String.format("Ошибка от потока %s. Статус: %d, Ответ: %s",
                        Thread.currentThread().getName(), response.statusCode(), response.body());
                System.err.println(errorMessage);
                throw new IOException("Сервер вернул ошибку: " + response.statusCode());
            }

        } catch (JsonProcessingException e) {
            throw new RuntimeException("Ошибка при сериализации документа в JSON", e);
        }
    }

    public interface RateLimiter {
        void acquire() throws InterruptedException;
    }

    public static final class SlidingWindowRateLimiter implements RateLimiter {
        private final long windowNanos;
        private final int limit;
        private final Deque<Long> timestamps = new ArrayDeque<>();
        private final ReentrantLock lock = new ReentrantLock();
        private final Condition condition = lock.newCondition();

        public SlidingWindowRateLimiter(TimeUnit unit, int limit) {
            if (unit == null) throw new IllegalArgumentException("TimeUnit не должен быть null");
            if (limit <= 0) throw new IllegalArgumentException("Limit должен быть положительным");
            this.windowNanos = unit.toNanos(1);
            this.limit = limit;
        }

        @Override
        public void acquire() throws InterruptedException {
            lock.lock();
            try {
                long now = System.nanoTime();
                while (true) {
                    evictExpired(now);
                    if (timestamps.size() < limit) {
                        timestamps.addLast(now);
                        return;
                    }

                    long earliest = timestamps.peekFirst();
                    long timeToWait = windowNanos - (now - earliest);

                    if (timeToWait <= 0) {
                        now = System.nanoTime();
                        continue;
                    }
                    condition.awaitNanos(timeToWait);
                    now = System.nanoTime();
                }
            } finally {
                lock.unlock();
            }
        }

        private void evictExpired(long now) {
            while (!timestamps.isEmpty() && (now - timestamps.peekFirst() >= windowNanos)) {
                timestamps.removeFirst();
            }
        }
    }

    public static class Document {
        @JsonProperty("description")
        public Description description;
        @JsonProperty("doc_id")
        public String docId;
        @JsonProperty("doc_type")
        public String docType = "LP_INTRODUCE_GOODS";
        @JsonProperty("owner_inn")
        public String ownerInn;
        @JsonProperty("products")
        public List<Product> products;
        @JsonProperty("reg_date")
        public String regDate;
    }
    public static class Description {
        @JsonProperty("participantInn")
        public String participantInn;
    }

    public static class Product {
        @JsonProperty("owner_inn")
        public String ownerInn;
        @JsonProperty("tnved_code")
        public String tnvedCode;
    }
}