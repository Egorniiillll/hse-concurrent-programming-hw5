package edu.hse.concurrency.links;

import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.StructuredTaskScope;
import java.util.concurrent.ThreadFactory;

import static edu.hse.concurrency.links.LinkResult.Status.HTTP_ERROR;
import static edu.hse.concurrency.links.LinkResult.Status.IO_ERROR;
import static edu.hse.concurrency.links.LinkResult.Status.OK;

public class LinkCheckerImpl implements LinkChecker {

    private final PageFetcher fetcher;
    private final ThreadFactory threadFactory;

    public LinkCheckerImpl(PageFetcher fetcher) {
        this(fetcher, Thread.ofVirtual().factory());
    }

    public LinkCheckerImpl(PageFetcher fetcher, ThreadFactory threadFactory) {
        this.fetcher = Objects.requireNonNull(fetcher);
        this.threadFactory = Objects.requireNonNull(threadFactory);
    }

    @Override
    public CheckReport check(CheckRequest request) throws InterruptedException {
        long started = System.nanoTime();
        Objects.requireNonNull(request);
        checkInterrupted();
        CheckReport report = ScopedValue.where(CheckContext.CHECK_ID, request.checkId())
                .call(() -> checkLevels(request, started + request.timeout().toNanos()));
        checkInterrupted();
        return report;
    }

    private CheckReport checkLevels(CheckRequest request, long deadline) throws InterruptedException {
        var results = new ConcurrentHashMap<URI, LinkResult>();
        var total = new Semaphore(request.maxConcurrentRequests());
        var hosts = new HashMap<String, Semaphore>();
        var seen = new HashSet<>(request.startUris());
        List<URI> level = request.startUris();

        for (int depth = 0; !level.isEmpty(); depth++) {
            checkInterrupted();
            if (deadline - System.nanoTime() <= 0) {
                return new CheckReport(true, results);
            }

            var next = new ArrayList<URI>();
            int pageDepth = depth;
            try (var scope = StructuredTaskScope.open(StructuredTaskScope.Joiner.<Page>awaitAllSuccessfulOrThrow(),
                    config -> config.withThreadFactory(threadFactory)
                            .withTimeout(Duration.ofNanos(Math.max(0, deadline - System.nanoTime()))))) {
                var tasks = new HashMap<URI, StructuredTaskScope.Subtask<Page>>();
                for (URI uri : level) {
                    if (scope.isCancelled() || Thread.currentThread().isInterrupted()
                            || deadline - System.nanoTime() <= 0) {
                        break;
                    }
                    Semaphore host = hosts.computeIfAbsent(uri.getHost(),
                            ignored -> new Semaphore(request.maxRequestsPerHost()));
                    tasks.put(uri, scope.fork(() -> checkPage(uri, pageDepth, deadline, host, total, results)));
                }
                scope.join();
                if (deadline - System.nanoTime() <= 0) {
                    return new CheckReport(true, results);
                }
                if (depth < request.maxDepth()) {
                    for (var entry : tasks.entrySet()) {
                        Page page = entry.getValue().get();
                        if (page == null) {
                            continue;
                        }
                        for (URI link : page.links()) {
                            checkInterrupted();
                            if (deadline - System.nanoTime() <= 0) {
                                return new CheckReport(true, results);
                            }
                            var target = PageUris.follow(entry.getKey(), link);
                            if (target.isPresent() && seen.add(target.get())) {
                                next.add(target.get());
                            }
                        }
                    }
                }
            } catch (StructuredTaskScope.TimeoutException timeout) {
                return new CheckReport(true, results);
            }
            level = next;
        }
        return new CheckReport(false, results);
    }

    private Page checkPage(URI uri, int depth, long deadline, Semaphore host, Semaphore total,
                           Map<URI, LinkResult> results) {
        try {
            host.acquire();
            try {
                total.acquire();
                try {
                    if (deadline - System.nanoTime() <= 0) {
                        return null;
                    }
                    Page page = fetcher.fetch(uri);
                    if (deadline - System.nanoTime() <= 0) {
                        return null;
                    }
                    boolean ok = page.statusCode() >= 200 && page.statusCode() < 300;
                    results.put(uri, new LinkResult(depth, ok ? OK : HTTP_ERROR, page.statusCode()));
                    return ok ? page : null;
                } catch (IOException error) {
                    if (deadline - System.nanoTime() > 0) {
                        results.put(uri, new LinkResult(depth, IO_ERROR, null));
                    }
                    return null;
                } finally {
                    total.release();
                }
            } finally {
                host.release();
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return null;
        }
    }

    private static void checkInterrupted() throws InterruptedException {
        if (Thread.interrupted()) {
            throw new InterruptedException();
        }
    }
}
