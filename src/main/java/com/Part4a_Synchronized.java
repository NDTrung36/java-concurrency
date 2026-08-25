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
 * =========================================================================================
 * PHẦN 4a - GIẢI QUYẾT RACE CONDITION BẰNG `synchronized`
 * =========================================================================================
 *
 * 1. NGUYÊN LÝ HOẠT ĐỘNG CỦA `synchronized`:
 * -----------------------------------------------------------------------------------------
 * - `synchronized` sử dụng cơ chế Monitor Lock (Intrinsic Lock / Mutex) gắn liền với mỗi Object trong Java.
 * - Khi một thread bước vào khối `synchronized (lock)`, nó phải chiếm giữ lock độc quyền của `lock`.
 * - Mọi thread khác muốn vào cùng khối code đó sẽ bị chặn (BLOCKED) và phải chờ trong hàng đợi cho đến
 *   khi thread đang giữ lock thoát ra và nhả lock.
 * - Đảm bảo 2 tính chất cốt lõi:
 *   + Atomicity (Tính nguyên tử): Toàn bộ khối code được thực thi trọn vẹn, không bị luồng khác chen ngang.
 *   + Visibility (Tính hiển thị): Mọi thay đổi biến bên trong khối lock sẽ được flush vào Main Memory khi
 *     nhả lock (thiết lập quan hệ Happens-Before theo JMM).
 *
 * 2. THIẾT KẾ ĐỒNG BỘ TRONG CLASS NÀY:
 * -----------------------------------------------------------------------------------------
 * - Ta chọn cách (i): Dùng một biến khóa tường minh `private final Object lock = new Object();`
 *   và bọc khối `synchronized (lock)` quanh toàn bộ đoạn cập nhật các biến: `successCount`, `totalAmount`,
 *   `amountByUser`, và `stockExported`.
 * - LÝ DO CHỌN: Việc cập nhật `totalAmount` và `amountByUser.merge(...)` cùng thuộc về 1 giao dịch nghiệp vụ
 *   (transaction). Đặt chúng trong cùng MỘT khối `synchronized` với chung 1 object lock đảm bảo tính nhất quán
 *   tuyệt đối: `totalAmount` LUÔN LUÔN bằng tổng giá trị của `amountByUser.values()`.
 */
public class Part4a_Synchronized {

    private static final Logger log = LoggerFactory.getLogger(Part4a_Synchronized.class);

    private static final int DEFAULT_ORDERS = 10_000;
    private static final int THREAD_COUNT = 10;
    private static final int INITIAL_STOCK = 100_000;

    public static class RunResult {
        public final int totalOrders;
        public final long successCount;
        public final long failedCount;
        public final long totalAmount;
        public final long stockExported;
        public final long stockRemaining;
        public final long userMapTotal;
        public final double elapsedMs;
        public final boolean isCorrect;
        public final String statusMessage;

        public RunResult(int totalOrders, long successCount, long failedCount, long totalAmount,
                         long stockExported, long stockRemaining, long userMapTotal,
                         double elapsedMs, boolean isCorrect, String statusMessage) {
            this.totalOrders = totalOrders;
            this.successCount = successCount;
            this.failedCount = failedCount;
            this.totalAmount = totalAmount;
            this.stockExported = stockExported;
            this.stockRemaining = stockRemaining;
            this.userMapTotal = userMapTotal;
            this.elapsedMs = elapsedMs;
            this.isCorrect = isCorrect;
            this.statusMessage = statusMessage;
        }
    }

    public static void main(String[] args) {
        int totalOrders = DEFAULT_ORDERS;
        if (args.length > 0) {
            try {
                totalOrders = Integer.parseInt(args[0]);
            } catch (NumberFormatException ignored) {}
        }

        log.info("=========================================================================================");
        log.info("        PHẦN 4a: GIẢI QUYẾT RACE CONDITION BẰNG TỪ KHÓA `synchronized`                   ");
        log.info("=========================================================================================");
        log.info("Cấu hình: {} Orders | {} Threads (FixedThreadPool)", totalOrders, THREAD_COUNT);

        log.info("Đang sinh danh sách order...");
        List<Order> orders = OrderGenerator.generate(totalOrders, 100, 200);

        log.info("Bắt đầu xử lý với cơ chế synchronized lock...");
        RunResult result = run(orders);

        printReport(result);
    }

    /**
     * Thực thi xử lý danh sách orders với cơ chế đồng bộ synchronized.
     */
    public static RunResult run(List<Order> orders) {
        final Object lock = new Object();
        final int[] successCount = {0};
        final int[] failedCount = {0};
        final long[] totalAmount = {0};
        final int[] stockExported = {0};
        final Map<Long, Long> amountByUser = new HashMap<>();

        long startTime = System.nanoTime();
        ExecutorService executor = Executors.newFixedThreadPool(THREAD_COUNT);
        List<Future<?>> futures = new ArrayList<>(orders.size());

        try {
            for (Order order : orders) {
                Future<?> future = executor.submit(() -> {
                    boolean ok = OrderProcessor.process(order);
                    if (ok) {
                        synchronized (lock) {
                            successCount[0]++;
                            totalAmount[0] += order.amount;
                            amountByUser.merge(order.userId, (long) order.amount, Long::sum);
                            if (stockExported[0] < INITIAL_STOCK) {
                                stockExported[0]++;
                            }
                        }
                    } else {
                        synchronized (lock) {
                            failedCount[0]++;
                        }
                    }
                });
                futures.add(future);
            }

            ExecutorUtils.awaitAll(futures);

        } catch (InterruptedException e) {
            log.warn("Quá trình bị ngắt: {}", e.getMessage());
            Thread.currentThread().interrupt();
        } finally {
            ExecutorUtils.shutdown(executor);
        }

        long endTime = System.nanoTime();
        double elapsedMs = (endTime - startTime) / 1_000_000.0;

        long userMapTotal = amountByUser.values().stream().mapToLong(Long::longValue).sum();
        long totalProcessed = successCount[0] + failedCount[0];
        boolean isCorrect = (totalProcessed == orders.size())
                && (userMapTotal == totalAmount[0])
                && (stockExported[0] <= INITIAL_STOCK);

        String statusMsg = isCorrect ? "OK - Kết quả chính xác (100% orders khớp)"
                : "LỖI - Vẫn còn race condition";

        return new RunResult(orders.size(), successCount[0], failedCount[0], totalAmount[0],
                stockExported[0], INITIAL_STOCK - stockExported[0], userMapTotal,
                elapsedMs, isCorrect, statusMsg);
    }

    private static void printReport(RunResult r) {
        log.info("");
        log.info("===== PHẦN 4a - KẾT QUẢ (`synchronized`) =====");
        log.info("Tổng số order        : {}", r.totalOrders);
        log.info("Thành công            : {}", r.successCount);
        log.info("Thất bại               : {}", r.failedCount);
        log.info("Tổng (Thành công + Thất bại): {}", r.successCount + r.failedCount);
        log.info("Tổng tiền thành công   : {}", r.totalAmount);
        log.info("Tổng tiền từ UserMap   : {}", r.userMapTotal);
        log.info("Xuất kho thành công    : {}", r.stockExported);
        log.info("Còn lại trong kho      : {}", r.stockRemaining);
        log.info("Thời gian xử lý (ms)   : {}", String.format("%.2f ms", r.elapsedMs));
        log.info("Trạng thái kiểm tra    : {}", r.statusMessage);
    }
}
