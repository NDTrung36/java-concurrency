package com;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

/**
 * PHẦN 2 - Xử lý đơn hàng bằng Thread Pool (ExecutorService - FixedThreadPool).
 *
 * 1. FixedThreadPool(10): Tạo một pool chứa cố định 10 worker threads tái sử dụng liên tục.
 *    Các task được submit vào một BlockingQueue nội bộ (LinkedBlockingQueue vô hạn).
 *
 * 2. Future: Đại diện cho kết quả của một tác vụ bất đồng bộ trong tương lai.
 *    Dùng `Future.get()` để đợi từng task hoàn thành (blocking) và bắt exception nếu task bị lỗi.
 *    Chọn cách submit từng task + lưu List<Future> + gọi Future.get() vì giúp kiểm soát chi tiết
 *    trạng thái hoàn thành và bắt lỗi của từng order riêng biệt.
 *
 * 3. CỐ Ý CHƯA XỬ LÝ RACE CONDITION:
 *    Các biến (successCount, failedCount, totalAmount, stockExported, amountByUser) ở đây
 *    là biến thường (non-atomic, không synchronized, HashMap thường). Nhiều thread cùng đọc và
 *    ghi đè (Read-Modify-Write) đồng thời sẽ dẫn đến hiện tượng Lost Update và sai lệch dữ liệu.
 *    Đây là bước đệm để khảo sát và phân tích trong PHẦN 3.
 */
public class Part2_ThreadPool {

    private static final Logger log = LoggerFactory.getLogger(Part2_ThreadPool.class);

    private static final int TOTAL_ORDERS = 100_000;
    private static final int THREAD_COUNT = 10;
    private static final int INITIAL_STOCK = 100_000;

    // Các biến trạng thái dùng chung (Shared State) - CỐ Ý KHÔNG ĐỒNG BỘ ĐỂ LỘ RACE CONDITION
    private static int successCount = 0;
    private static int failedCount = 0;
    private static long totalAmount = 0;
    private static int stockExported = 0;
    private static final Map<Long, Long> amountByUser = new HashMap<>(); // HashMap không thread-safe

    public static void main(String[] args) {
        log.info("Đang sinh {} orders...", TOTAL_ORDERS);
        List<Order> orders = OrderGenerator.generate(TOTAL_ORDERS, 100, 200);

        log.info("Bắt đầu xử lý với FixedThreadPool ({} threads)...", THREAD_COUNT);
        long startTime = System.nanoTime();

        ExecutorService executor = Executors.newFixedThreadPool(THREAD_COUNT);
        List<Future<?>> futures = new ArrayList<>(orders.size());

        try {
            // 1. Submit từng order thành 1 task vào thread pool
            for (Order order : orders) {
                // ?: unknown type — Runnable không trả về giá trị nên Future<?>.get() luôn là null
                Future<?> future = executor.submit(() -> {
                    boolean ok = OrderProcessor.process(order);
                    if (ok) {
                        successCount++;
                        totalAmount += order.amount;
                        amountByUser.merge(order.userId, (long) order.amount, Long::sum);
                        if (stockExported < INITIAL_STOCK) {
                            stockExported++;
                        }
                    } else {
                        failedCount++;
                    }
                });
                futures.add(future);
            }

            // 2. Chờ toàn bộ task hoàn thành thông qua Future.get()
            ExecutorUtils.awaitAll(futures);

        } catch (InterruptedException e) {
            log.warn("Quá trình xử lý bị ngắt quãng: {}", e.getMessage());
            Thread.currentThread().interrupt();
        } finally {
            // 3. Đảm bảo shutdown ExecutorService đúng quy trình trong try/finally
            ExecutorUtils.shutdown(executor);
        }

        long endTime = System.nanoTime();
        double elapsedMs = (endTime - startTime) / 1_000_000.0;

        printReport(orders.size(), successCount, failedCount, totalAmount,
                stockExported, INITIAL_STOCK - stockExported, amountByUser, elapsedMs);
    }

    private static void printReport(int total, int success, int failed, long totalAmount,
                                     int stockExported, int stockRemaining,
                                     Map<Long, Long> amountByUser, double elapsedMs) {
        double estimatedSingleThreadMs = total * 10.0;
        double speedup = estimatedSingleThreadMs / elapsedMs;

        log.info("");
        log.info("===== PHẦN 2 - KẾT QUẢ (THREAD POOL - {} THREADS) =====", THREAD_COUNT);
        log.info("Tổng số order        : {}", total);
        log.info("Thành công            : {}", success);
        log.info("Thất bại               : {}", failed);
        log.info("Tổng (Thành công + Thất bại): {}", success + failed);
        log.info("Tổng tiền thành công   : {}", totalAmount);
        log.info("Xuất kho thành công    : {}", stockExported);
        log.info("Còn lại trong kho      : {}", stockRemaining);
        log.info("Thời gian xử lý (ms)   : {}", String.format("%.2f ms", elapsedMs));
        log.info("Ước tính Phần 1 (ms)   : ~{} ms (~{}s)",
                String.format("%.2f", estimatedSingleThreadMs), (long)(estimatedSingleThreadMs / 1000));
        log.info("Tăng tốc độ (Speedup)  : ~{} so với 1 Thread", String.format("%.2fx", speedup));
        log.info("Tổng tiền theo userId (top 5 hiển thị):");
        ReportPrinter.printAmountByUser(amountByUser);
    }
}
