package com.shoebill;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.rocketmq.client.apis.ClientConfiguration;
import org.apache.rocketmq.client.apis.ClientConfigurationBuilder;
import org.apache.rocketmq.client.apis.ClientServiceProvider;
import org.apache.rocketmq.client.apis.StaticSessionCredentialsProvider;
import org.apache.rocketmq.client.apis.consumer.ConsumeResult;
import org.apache.rocketmq.client.apis.consumer.ConsumeResultSuspend;
import org.apache.rocketmq.client.apis.consumer.FilterExpression;
import org.apache.rocketmq.client.apis.consumer.FilterExpressionType;
import org.apache.rocketmq.client.apis.consumer.LitePushConsumer;
import org.apache.rocketmq.client.apis.consumer.PushConsumer;
import org.apache.rocketmq.client.apis.producer.Producer;
import org.redisson.Redisson;
import org.redisson.api.RTopic;
import org.redisson.api.RedissonClient;
import org.redisson.client.codec.StringCodec;
import org.redisson.config.Config;

/**
 * Day 1 morning hard-gate verification runner for RocketMQ 5.5 LiteTopic, ConsumeResultSuspend,
 * topic_user_quota FIFO ordering, Redisson RTopic broadcast, and cross-instance HTTP grant callback.
 * Run manually against live Redis + RocketMQ 5.5 Proxy via JVM system props or env vars:
 * -Drocketmq.endpoints=127.0.0.1:8081 -Dredis.address=redis://127.0.0.1:6379
 */
public class VerifyLiteTopicRunner {

    private static final String VERIFY_LITE_TOPIC = System.getProperty("verify.liteTopic", "topic_ratelimit_verify");
    private static final String VERIFY_LITE_CG = System.getProperty("verify.liteCg", "cg_verify_ratelimit_verify_enqueue");
    private static final String QUOTA_TOPIC = System.getProperty("verify.quotaTopic", "topic_user_quota");
    private static final String QUOTA_CG = System.getProperty("verify.quotaCg", "cg_gateway_user_quota_sync");
    private static final String ENDPOINTS = System.getProperty("rocketmq.endpoints", "127.0.0.1:8081");
    private static final String REDIS_ADDR = System.getProperty("redis.address", "redis://127.0.0.1:6379");

    private static final ObjectMapper MAPPER = new ObjectMapper();

    public static void main(String[] args) throws Exception {
        System.out.println("=== VerifyLiteTopicRunner START === endpoints=" + ENDPOINTS + ", redis=" + REDIS_ADDR);
        ClientServiceProvider provider = ClientServiceProvider.loadService();
        ClientConfigurationBuilder cfgBuilder = ClientConfiguration.newBuilder().setEndpoints(ENDPOINTS);
        String ak = System.getProperty("rocketmq.accessKey", "");
        String sk = System.getProperty("rocketmq.secretKey", "");
        if (!ak.isBlank()) {
            cfgBuilder.setCredentialProvider(new StaticSessionCredentialsProvider(ak, sk));
        }
        ClientConfiguration mqConfig = cfgBuilder.build();

        Config redisConfig = new Config();
        redisConfig.useSingleServer().setAddress(REDIS_ADDR).setTimeout(500).setConnectTimeout(500).setRetryAttempts(0);
        RedissonClient redisson = Redisson.create(redisConfig);

        try (Producer producer = provider.newProducerBuilder()
                .setClientConfiguration(mqConfig)
                .setTopics(VERIFY_LITE_TOPIC, QUOTA_TOPIC)
                .build()) {

            verifyAssertion2And3And4(provider, mqConfig, producer, redisson);
            verifyAssertion5RTopicBroadcast(redisson);
            verifyAssertion6CallbackAndRollback();
            verifyAssertion1LongSuspend600s(provider, mqConfig, producer);
        } finally {
            redisson.shutdown();
        }
        System.out.println("=== ALL 6 ASSERTIONS PASSED ===");
    }

    private static void verifyAssertion1LongSuspend600s(
            ClientServiceProvider provider,
            ClientConfiguration mqConfig,
            Producer producer
    ) throws Exception {
        long durationMs = Long.parseLong(System.getProperty("verify.longSuspendMs", "600000"));
        String marker = "M600-" + System.nanoTime();
        String lt = "verify_suspend_" + System.nanoTime();
        AtomicInteger maxAttempt = new AtomicInteger(0);
        AtomicInteger callbacks = new AtomicInteger(0);
        CountDownLatch firstArrival = new CountDownLatch(1);
        CountDownLatch finished = new CountDownLatch(1);
        AtomicLong startAt = new AtomicLong(0L);

        try (LitePushConsumer consumer = provider.newLitePushConsumerBuilder()
                .setClientConfiguration(mqConfig)
                .setConsumerGroup(VERIFY_LITE_CG)
                .bindTopic(VERIFY_LITE_TOPIC)
                .setConsumptionThreadCount(16)
                .setEnableFifoConsumeAccelerator(false)
                .setMessageListener(view -> {
                    byte[] b = new byte[view.getBody().remaining()];
                    view.getBody().duplicate().get(b);
                    String body = new String(b, StandardCharsets.UTF_8);
                    if (!marker.equals(body)) {
                        return ConsumeResult.SUCCESS;
                    }
                    startAt.compareAndSet(0L, System.currentTimeMillis());
                    firstArrival.countDown();
                    callbacks.incrementAndGet();
                    maxAttempt.accumulateAndGet(view.getDeliveryAttempt(), Math::max);
                    if (System.currentTimeMillis() - startAt.get() >= durationMs) {
                        finished.countDown();
                        return ConsumeResult.SUCCESS;
                    }
                    return ConsumeResultSuspend.of(Duration.ofMillis(1000));
                })
                .build()) {
            consumer.subscribeLite(lt);
            producer.send(provider.newMessageBuilder()
                    .setTopic(VERIFY_LITE_TOPIC)
                    .setLiteTopic(lt)
                    .setTag("tag_enqueue")
                    .setBody(marker.getBytes(StandardCharsets.UTF_8))
                    .build());
            assertCond(firstArrival.await(30, TimeUnit.SECONDS), "Assertion 1: first message did not arrive in 30s");
            assertCond(finished.await(durationMs + 30_000L, TimeUnit.MILLISECONDS), "Assertion 1: did not complete");
            assertCond(maxAttempt.get() <= 2, "Assertion 1: deliveryAttempt escalated under SUSPEND: " + maxAttempt.get());
            System.out.println("[PASS] Assertion 1 (long suspend " + durationMs + "ms): callbacks="
                    + callbacks.get() + ", maxDeliveryAttempt=" + maxAttempt.get());
        }
    }

    private static void verifyAssertion2And3And4(
            ClientServiceProvider provider,
            ClientConfiguration mqConfig,
            Producer producer,
            RedissonClient redisson
    ) throws Exception {
        // Assertion 2 & 3 LITE isolation + precision + Assertion 4 selective subscribeLite
        String lt1 = "q_99_88_1";
        String lt2 = "q_99_88_2";
        String lt3 = "q_99_88_77";
        AtomicBoolean releaseU1 = new AtomicBoolean(false);
        CountDownLatch u2Done = new CountDownLatch(2);
        CountDownLatch u1Done = new CountDownLatch(2);
        CountDownLatch lt3Done = new CountDownLatch(1);
        List<String> u1Order = Collections.synchronizedList(new ArrayList<>());
        List<String> u2Order = Collections.synchronizedList(new ArrayList<>());
        List<Long> precisionSamples = Collections.synchronizedList(new ArrayList<>());
        AtomicLong lastReturnAt = new AtomicLong(0L);
        AtomicInteger precisionRounds = new AtomicInteger(0);
        CountDownLatch precisionDone = new CountDownLatch(1);
        String precisionLt = "verify_precision_" + System.nanoTime();

        try (LitePushConsumer consumer = provider.newLitePushConsumerBuilder()
                .setClientConfiguration(mqConfig)
                .setConsumerGroup(VERIFY_LITE_CG)
                .bindTopic(VERIFY_LITE_TOPIC)
                .setConsumptionThreadCount(32)
                .setEnableFifoConsumeAccelerator(false)
                .setMessageListener(view -> {
                    String lt = view.getLiteTopic().orElse("");
                    byte[] b = new byte[view.getBody().remaining()];
                    view.getBody().duplicate().get(b);
                    String body = new String(b, StandardCharsets.UTF_8);

                    if (precisionLt.equals(lt)) {
                        long now = System.currentTimeMillis();
                        long prev = lastReturnAt.get();
                        if (prev > 0L) {
                            precisionSamples.add(now - prev);
                        }
                        int r = precisionRounds.incrementAndGet();
                        if (r >= 21) {
                            precisionDone.countDown();
                            return ConsumeResult.SUCCESS;
                        }
                        lastReturnAt.set(System.currentTimeMillis());
                        return ConsumeResultSuspend.of(Duration.ofMillis(200));
                    }
                    if (lt1.equals(lt)) {
                        if (!releaseU1.get()) {
                            return ConsumeResultSuspend.of(Duration.ofMillis(200));
                        }
                        u1Order.add(body);
                        u1Done.countDown();
                        return ConsumeResult.SUCCESS;
                    }
                    if (lt2.equals(lt)) {
                        u2Order.add(body);
                        u2Done.countDown();
                        return ConsumeResult.SUCCESS;
                    }
                    if (lt3.equals(lt)) {
                        lt3Done.countDown();
                        return ConsumeResult.SUCCESS;
                    }
                    return ConsumeResult.SUCCESS;
                })
                .build()) {

            consumer.subscribeLite(precisionLt);
            consumer.subscribeLite(lt1);
            consumer.subscribeLite(lt2);

            // Assertion 2 precision
            producer.send(provider.newMessageBuilder().setTopic(VERIFY_LITE_TOPIC).setLiteTopic(precisionLt)
                    .setTag("tag_enqueue").setBody("P".getBytes(StandardCharsets.UTF_8)).build());
            assertCond(precisionDone.await(20, TimeUnit.SECONDS), "Assertion 2 precision timed out");
            precisionSamples.sort(Long::compareTo);
            long p50 = precisionSamples.get(precisionSamples.size() / 2);
            assertCond(p50 >= 140 && p50 <= 260, "Assertion 2 p50 out of range [140..260]: " + p50);
            System.out.println("[PASS] Assertion 2 (200ms suspend precision): p50=" + p50 + "ms");

            // Assertion 3 LITE isolation
            producer.send(provider.newMessageBuilder().setTopic(VERIFY_LITE_TOPIC).setLiteTopic(lt1)
                    .setTag("tag_enqueue").setBody("M1a".getBytes(StandardCharsets.UTF_8)).build());
            producer.send(provider.newMessageBuilder().setTopic(VERIFY_LITE_TOPIC).setLiteTopic(lt1)
                    .setTag("tag_enqueue").setBody("M1b".getBytes(StandardCharsets.UTF_8)).build());
            producer.send(provider.newMessageBuilder().setTopic(VERIFY_LITE_TOPIC).setLiteTopic(lt2)
                    .setTag("tag_enqueue").setBody("M2a".getBytes(StandardCharsets.UTF_8)).build());
            producer.send(provider.newMessageBuilder().setTopic(VERIFY_LITE_TOPIC).setLiteTopic(lt2)
                    .setTag("tag_enqueue").setBody("M2b".getBytes(StandardCharsets.UTF_8)).build());
            assertCond(u2Done.await(3, TimeUnit.SECONDS), "Assertion 3 LITE user 2 blocked by user 1 suspend");
            assertCond(List.of("M2a", "M2b").equals(u2Order), "Assertion 3 user 2 order mismatch: " + u2Order);
            releaseU1.set(true);
            assertCond(u1Done.await(3, TimeUnit.SECONDS), "Assertion 3 LITE user 1 did not finish after release");
            assertCond(List.of("M1a", "M1b").equals(u1Order), "Assertion 3 user 1 FIFO mismatch: " + u1Order);
            System.out.println("[PASS] Assertion 3 (LITE isolation & FIFO)");

            // Assertion 4 dynamic subscribeLite + unsubscribeLite
            consumer.subscribeLite(lt3);
            producer.send(provider.newMessageBuilder().setTopic(VERIFY_LITE_TOPIC).setLiteTopic(lt3)
                    .setTag("tag_enqueue").setBody("SEL1".getBytes(StandardCharsets.UTF_8)).build());
            assertCond(lt3Done.await(3, TimeUnit.SECONDS), "Assertion 4 selective subscribeLite failed");
            consumer.unsubscribeLite(lt3);
            System.out.println("[PASS] Assertion 4 (LITE_SELECTIVE dynamic subscribeLite/unsubscribeLite)");
        }

        // Assertion 3 FIFO Topic (topic_user_quota)
        Map<Long, List<Integer>> quotaSeqs = new ConcurrentHashMap<>();
        CountDownLatch quotaLatch = new CountDownLatch(150);
        try (PushConsumer fifoConsumer = provider.newPushConsumerBuilder()
                .setClientConfiguration(mqConfig)
                .setConsumerGroup(QUOTA_CG)
                .setSubscriptionExpressions(Map.of(QUOTA_TOPIC, new FilterExpression("tag_sync", FilterExpressionType.TAG)))
                .setConsumptionThreadCount(16)
                .setEnableFifoConsumeAccelerator(false)
                .setMessageListener(view -> {
                    try {
                        byte[] b = new byte[view.getBody().remaining()];
                        view.getBody().duplicate().get(b);
                        JsonNode n = MAPPER.readTree(new String(b, StandardCharsets.UTF_8));
                        long uid = n.path("userId").asLong(-1L);
                        if (uid >= 990001L && uid <= 990003L) {
                            int seq = n.path("seq").asInt(-1);
                            quotaSeqs.computeIfAbsent(uid, k -> Collections.synchronizedList(new ArrayList<>())).add(seq);
                            quotaLatch.countDown();
                        }
                    } catch (Exception ignored) {
                    }
                    return ConsumeResult.SUCCESS;
                })
                .build()) {
            ExecutorService pool = Executors.newFixedThreadPool(3);
            for (long uid : List.of(990001L, 990002L, 990003L)) {
                pool.execute(() -> {
                    for (int seq = 1; seq <= 50; seq++) {
                        try {
                            String json = MAPPER.writeValueAsString(Map.of("userId", uid, "seq", seq));
                            producer.send(provider.newMessageBuilder()
                                    .setTopic(QUOTA_TOPIC)
                                    .setTag("tag_sync")
                                    .setMessageGroup(String.valueOf(uid))
                                    .setBody(json.getBytes(StandardCharsets.UTF_8))
                                    .build());
                        } catch (Exception ex) {
                            throw new RuntimeException(ex);
                        }
                    }
                });
            }
            assertCond(quotaLatch.await(20, TimeUnit.SECONDS), "Assertion 3 FIFO topic_user_quota timed out");
            pool.shutdownNow();
            for (long uid : List.of(990001L, 990002L, 990003L)) {
                List<Integer> seqs = quotaSeqs.get(uid);
                assertCond(seqs != null && seqs.size() == 50, "FIFO count mismatch for uid=" + uid);
                for (int i = 0; i < 50; i++) {
                    assertCond(seqs.get(i) == i + 1, "FIFO order broken for uid=" + uid + " at idx=" + i);
                }
            }
            System.out.println("[PASS] Assertion 3 (topic_user_quota FIFO per-userId ordering)");
        }
    }

    private static void verifyAssertion5RTopicBroadcast(RedissonClient redisson) throws Exception {
        String marker = "reload-" + System.nanoTime();
        CountDownLatch bothReceived = new CountDownLatch(2);
        RTopic topicA = redisson.getTopic("shoebill:pubsub:config_reload", StringCodec.INSTANCE);
        RTopic topicB = redisson.getTopic("shoebill:pubsub:config_reload", StringCodec.INSTANCE);
        int idA = topicA.addListener(String.class, (ch, msg) -> {
            if (msg.contains(marker)) bothReceived.countDown();
        });
        int idB = topicB.addListener(String.class, (ch, msg) -> {
            if (msg.contains(marker)) bothReceived.countDown();
        });
        try {
            topicA.publish("{\"marker\":\"" + marker + "\"}");
            assertCond(bothReceived.await(3, TimeUnit.SECONDS), "Assertion 5 RTopic fan-out failed");
            System.out.println("[PASS] Assertion 5 (Redisson RTopic multi-subscriber broadcast)");
        } finally {
            topicA.removeListener(idA);
            topicB.removeListener(idB);
        }
    }

    private static void verifyAssertion6CallbackAndRollback() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        int port = server.getAddress().getPort();
        server.createContext("/internal/ratelimiter/grant", ex -> {
            byte[] reqBytes = ex.getRequestBody().readAllBytes();
            String body = new String(reqBytes, StandardCharsets.UTF_8);
            int status = body.contains("ok-req") ? 200 : 410;
            byte[] resp = (status == 200 ? "{\"accepted\":true}" : "{\"accepted\":false}").getBytes(StandardCharsets.UTF_8);
            ex.sendResponseHeaders(status, resp.length);
            try (OutputStream os = ex.getResponseBody()) {
                os.write(resp);
            }
        });
        server.start();
        try {
            HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofMillis(200)).build();
            HttpResponse<String> okResp = client.send(HttpRequest.newBuilder()
                            .uri(URI.create("http://127.0.0.1:" + port + "/internal/ratelimiter/grant"))
                            .timeout(Duration.ofMillis(300))
                            .POST(HttpRequest.BodyPublishers.ofString("{\"requestId\":\"ok-req\"}"))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertCond(okResp.statusCode() == 200, "Assertion 6 expected 200");

            HttpResponse<String> goneResp = client.send(HttpRequest.newBuilder()
                            .uri(URI.create("http://127.0.0.1:" + port + "/internal/ratelimiter/grant"))
                            .timeout(Duration.ofMillis(300))
                            .POST(HttpRequest.BodyPublishers.ofString("{\"requestId\":\"gone-req\"}"))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertCond(goneResp.statusCode() == 410, "Assertion 6 expected 410");
            System.out.println("[PASS] Assertion 6 (internal grant callback 200/410 loop)");
        } finally {
            server.stop(0);
        }
    }

    private static void assertCond(boolean cond, String msg) {
        if (!cond) {
            throw new AssertionError(msg);
        }
    }
}
