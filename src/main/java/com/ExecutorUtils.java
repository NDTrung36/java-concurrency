package com;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * Tiện ích quản lý vòng đời ExecutorService.
 * Tập trung logic shutdown an toàn và đợi futures để tái sử dụng cho tất cả các Part.
 */
public class ExecutorUtils {

    private static final Logger log = LoggerFactory.getLogger(ExecutorUtils.class);

    private ExecutorUtils() {}

    /**
     * Shutdown ExecutorService an toàn:
     * 1. Gọi shutdown() để ngừng nhận task mới.
     * 2. Chờ các task đang chạy hoàn tất (timeout 10 phút).
     * 3. Nếu quá timeout hoặc bị interrupt, gọi shutdownNow() để ép dừng.
     *
     * @param executor ExecutorService cần shutdown.
     */
    public static void shutdown(ExecutorService executor) {
        executor.shutdown();
        try {
            if (!executor.awaitTermination(10, TimeUnit.MINUTES)) {
                log.warn("Thread pool chưa hoàn thành sau thời gian chờ, ép buộc dừng...");
                executor.shutdownNow();
                if (!executor.awaitTermination(60, TimeUnit.SECONDS)) {
                    log.error("Thread pool không thể dừng hoàn toàn.");
                }
            }
        } catch (InterruptedException ie) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Shutdown ThreadPoolExecutor an toàn kèm tên để dễ phân biệt trong log.
     *
     * @param executor ThreadPoolExecutor cần shutdown.
     * @param name     Tên định danh hiển thị trong log lỗi.
     */
    public static void shutdown(ThreadPoolExecutor executor, String name) {
        executor.shutdown();
        try {
            if (!executor.awaitTermination(10, TimeUnit.MINUTES)) {
                log.warn("[{}] Quá thời gian chờ, ép buộc shutdownNow...", name);
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Đợi toàn bộ Future trong danh sách hoàn thành.
     * Bắt và log ExecutionException của từng task riêng lẻ mà không làm hỏng các task còn lại.
     *
     * @param futures Danh sách Future cần đợi.
     * @throws InterruptedException nếu luồng hiện tại bị interrupt trong lúc chờ.
     */
    public static void awaitAll(List<Future<?>> futures) throws InterruptedException {
        for (Future<?> future : futures) {
            try {
                future.get();
            } catch (ExecutionException e) {
                log.error("Lỗi khi thực thi task: {}", e.getCause().toString());
            }
        }
    }
}
