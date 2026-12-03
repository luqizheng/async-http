import com.async.AsyncClient;
import com.async.AsyncException;
import com.async.AsyncRequest;
import com.async.AsyncResponse;
import com.async.SubmitResult;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Optional;

/** Smoke test against a local async-http (1831) + mock upstream (9999). */
public class SdkSmoke {

    static int failures = 0;

    static void check(boolean condition, String label) {
        System.out.println((condition ? "PASS " : "FAIL ") + label);
        if (!condition) failures++;
    }

    public static void main(String[] args) throws Exception {
        Path smokeDir = Path.of("target", "sdk-smoke-out");
        AsyncClient client = AsyncClient.builder("http://127.0.0.1:1831")
                .submitTimeout(Duration.ofSeconds(30))
                .pollInterval(Duration.ofMillis(500))
                .build();

        // 1. fast upstream -> done, fetch the result right away
        SubmitResult fast = client.submitGet("127.0.0.1:9999", "/fast?pageIndex=1&pageSize=100");
        check(fast.isDone(), "fast submit reports done");
        check("200".equals(String.valueOf(fast.getUpstreamStatus())), "fast envelope carries upstreamStatus 200");
        check(fast.getTaskId() != null && !fast.getTaskId().isEmpty(), "fast envelope carries taskId");
        check(fast.getTime() != null && fast.getTime().length() == 17, "fast envelope carries time");
        Optional<AsyncResponse> result = client.getResult(fast.getTaskId());
        check(result.isPresent() && result.get().statusCode() == 200, "getResult returns the upstream 200");
        check(result.flatMap(r -> r.header("x-mock-upstream")).isPresent(), "upstream headers are replayed");
        check(result.get().bodyAsString().contains("rows"), "upstream body is replayed");

        // 2. slow upstream -> pending, then awaitResult
        SubmitResult slow = client.submitGet("127.0.0.1:9999", "/slow?seconds=7");
        check(slow.isPending(), "slow submit reports pending");
        check(!client.isFinished(slow.getTaskId()), "getStatus reports false while running");
        long startedAt = System.nanoTime();
        AsyncResponse slowResult = client.awaitResult(slow.getTaskId(), Duration.ofSeconds(30));
        long waitedMs = (System.nanoTime() - startedAt) / 1_000_000;
        check(slowResult.statusCode() == 200 && slowResult.bodyAsString().contains("slept"),
                "awaitResult returns the finished result");
        check(waitedMs >= 1_000, "awaitResult actually waited (" + waitedMs + " ms)");

        // 3. POST json with headers, UTF-8 body round-trip
        SubmitResult post = client.submit(AsyncRequest.method("POST")
                .asyncHost("127.0.0.1:9999")
                .path("/echo?sdk=1")
                .header("X-Token", "sdk-123")
                .body("{\"name\":\"测试\"}")
                .build());
        check(post.isDone(), "post submit reports done");
        AsyncResponse echo = client.awaitResult(post.getTaskId());
        String echoed = echo.bodyAsString();
        // the mock echoes the body inside a JSON string, so quotes are escaped;
        // the characters themselves are the UTF-8 proof
        check(echoed.contains("测试"), "UTF-8 body survived the round-trip");
        check(echoed.toLowerCase().contains("x-token") && echoed.contains("sdk-123"), "custom headers reached upstream");

        // 4. unreachable upstream -> failed, getResult reports 502
        SubmitResult down = client.submitGet("127.0.0.1:1", "/x");
        check(down.isFailed() && down.getError() != null, "unreachable upstream reports failed + error");
        AsyncResponse failedResult = client.awaitResult(down.getTaskId());
        check(failedResult.statusCode() == 502 && !failedResult.isSuccessful(),
                "getResult for a failed task is the service's 502");

        // 5. bad ASYNC_HOST -> AsyncException with 400
        try {
            client.submitGet("bad-host/path", "/x");
            check(false, "invalid ASYNC_HOST throws");
        } catch (AsyncException e) {
            check(e.statusCode() == 400, "invalid ASYNC_HOST throws with 400: " + e.getMessage());
        }

        // 6. execute(): submit + wait in one call
        AsyncResponse executed = client.execute(
                AsyncRequest.get("127.0.0.1:9999", "/fast"));
        check(executed.isSuccessful() && executed.bodyAsString().contains("rows"), "execute() returns the final result");

        // 7. file response: save the download through the SDK
        SubmitResult fileTask = client.submitGet("127.0.0.1:9999", "/file?kb=64");
        AsyncResponse file = client.awaitResult(fileTask.getTaskId(), Duration.ofSeconds(20));
        Path saved = smokeDir.resolve("download.bin");
        file.saveTo(saved);
        check(file.header("content-disposition").isPresent()
                && Files.size(saved) == 64 * 1024,
                "file response saved to disk with the right size");

        System.out.println(failures == 0 ? "\nSDK SMOKE OK" : "\nSDK SMOKE FAILED: " + failures);
        if (failures > 0) {
            System.exit(1);
        }
    }
}
