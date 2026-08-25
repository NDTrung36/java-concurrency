package com;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * =========================================================================================
 * PHẦN 4b - GIẢI QUYẾT RACE CONDITION BẰNG CÁC LỚP `Atomic*` & `ConcurrentHashMap`
 * =========================================================================================
 *
 * 1. NGUYÊN LÝ HOẠT ĐỘNG CỦA CÁC LỚP ATOMIC:
 * -----------------------------------------------------------------------------------------
 * - `AtomicInteger`, `AtomicLong` không sử dụng khóa chặn (Lock-Free / Non-Blocking).
 * - Chúng dựa trên lệnh phần cứng nguyên tử CAS (Compare-And-Swap) được hỗ trợ trực tiếp bởi CPU
 *   (thông qua `Unsafe` / `VarHandle` trong JDK).
 * - Cơ chế CAS:
 *   + Đọc giá trị hiện tại (Expected Value).
 *   + Thực hiện tính toán giá trị mới (New Value).
 *   + Gửi lệnh CAS(MemoryAddress, ExpectedValue, NewValue) tới CPU. Nếu tại thời điểm ghi, giá trị
 *     trong bộ nhớ vẫn bằng ExpectedValue thì ghi NewValue thành công. Nếu bị luồng khác sửa đổi
 *     trước, CAS thất bại và vòng lặp sẽ tự động thử lại (Spin-Lock retry).
 *
 * 2. GIẢI THÍCH `computeIfAbsent(userId, k -> new AtomicLong()).addAndGet(amount)` VS `merge()`:
 * -----------------------------------------------------------------------------------------
 * - Cách 1: `ConcurrentHashMap.merge(userId, (long) amount, Long::sum)`:
 *   + Ưu điểm: Cú pháp ngắn gọn, trực quan.
 *   + Nhược điểm: Kiểu `Long` là đối tượng bất biến (Immutable Object). Mỗi lần gọi `merge()` khi cộng
 *     dồn số tiền, Java phải tạo ra (allocate) một đối tượng `Long` mới trên Heap do cơ chế Auto-boxing.
 *     Với 100.000 orders, hàng chục nghìn object rác sẽ được tạo ra, làm tăng áp lực lên Garbage Collector (GC).
 * - Cách 2 (ĐƯỢC CHỌN): `computeIfAbsent(userId, k -> new AtomicLong()).addAndGet(amount)`:
 *   + Ưu điểm: Chỉ khởi tạo đối tượng `AtomicLong` đúng 1 lần đầu tiên khi `userId` chưa có trong Map.
 *     Các lần cập nhật tiếp theo của cùng `userId` sẽ gọi trực tiếp `.addAndGet(amount)` — biến đổi giá trị
 *     nguyên thủy (primitive `long`) bên trong bộ nhớ của `AtomicLong` tại chỗ bằng CAS mà KHÔNG TẠO BẤT KỲ
 *     OBJECT MỚI NÀO.
 *
 * 3. XỬ LÝ CHECK-THEN-ACT XUẤT KHO VỚI CAS:
 * -----------------------------------------------------------------------------------------
 * - Dùng `stockExported.updateAndGet(curr -> curr < INITIAL_STOCK ? curr + 1 : curr)` để đảm bảo việc
 *   kiểm tra tồn kho và tăng biến đếm diễn ra nguyên tử, không bị vượt giới hạn kho.
 */
public class Part4b_Atomic {

    private static final Logger log = LoggerFactory.getLogger(Part4b_Atomic.class);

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
        log.info("      PHẦN 4b: GIẢI QUYẾT RACE CONDITION BẰNG `Atomic*` & `ConcurrentHashMap`            ");
        log.info("=========================================================================================");
        log.info("Cấu hình: {} Orders | {} Threads (FixedThreadPool)", totalOrders, THREAD_COUNT);

        log.info("Đang sinh danh sách order...");
        List<Order> orders = OrderGenerator.generate(totalOrders, 100, 200);

        log.info("Bắt đầu xử lý với cơ chế Lock-Free Atomic...");
        RunResult result = run(orders);

        printReport(result);
    }

    /**
     * Thực thi xử lý danh sách orders với các lớp Atomic và ConcurrentHashMap.
     */
    public static RunResult run(List<Order> orders) {
        final AtomicInteger successCount = new AtomicInteger(0);
        final AtomicInteger failedCount = new AtomicInteger(0);
        final AtomicLong totalAmount = new AtomicLong(0);
        final AtomicInteger stockExported = new AtomicInteger(0);
        final ConcurrentHashMap<Long, AtomicLong> amountByUser = new ConcurrentHashMap<>();

        long startTime = System.nanoTime();
        ExecutorService executor = Executors.newFixedThreadPool(THREAD_COUNT);
        List<Future<?>> futures = new ArrayList<>(orders.size());

        try {
            for (Order order : orders) {
                Future<?> future = executor.submit(() -> {
                    boolean ok = OrderProcessor.process(order);
                    if (ok) {
                        successCount.incrementAndGet();
                        totalAmount.addAndGet(order.amount);
                        amountByUser.computeIfAbsent(order.userId, k -> new AtomicLong(0))
                                    .addAndGet(order.amount);
                        stockExported.updateAndGet(curr -> curr < INITIAL_STOCK ? curr + 1 : curr);
                    } else {
                        failedCount.incrementAndGet();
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

        long userMapTotal = amountByUser.values().stream().mapToLong(AtomicLong::get).sum();
        long finalSuccess = successCount.get();
        long finalFailed = failedCount.get();
        long finalTotalAmount = totalAmount.get();
        long finalStockExported = stockExported.get();

        long totalProcessed = finalSuccess + finalFailed;
        boolean isCorrect = (totalProcessed == orders.size())
                && (userMapTotal == finalTotalAmount)
                && (finalStockExported <= INITIAL_STOCK);

        String statusMsg = isCorrect ? "OK - Kết quả chính xác (100% orders khớp)"
                : "LỖI - Vẫn còn race condition";

        return new RunResult(orders.size(), finalSuccess, finalFailed, finalTotalAmount,
                finalStockExported, INITIAL_STOCK - finalStockExported, userMapTotal,
                elapsedMs, isCorrect, statusMsg);
    }

    private static void printReport(RunResult r) {
        log.info("");
        log.info("===== PHẦN 4b - KẾT QUẢ (`Atomic*` + `ConcurrentHashMap`) =====");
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
