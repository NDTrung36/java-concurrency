package com;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.LongAdder;

/**
 * =========================================================================================
 * PHẦN 4c - GIẢI QUYẾT RACE CONDITION BẰNG `LongAdder` & `ConcurrentHashMap`
 * =========================================================================================
 *
 * 1. NGUYÊN LÝ HOẠT ĐỘNG CỦA `LongAdder` (CƠ CHẾ STRIPING / CELL ARRAYS):
 * -----------------------------------------------------------------------------------------
 * - `AtomicLong` gặp điểm nghẽn hiệu năng khi số lượng luồng lớn (High Contention): nhiều luồng cùng
 *   tranh chấp thực hiện lệnh CAS trên CÙNG MỘT ô nhớ, dẫn đến hiện tượng CAS thất bại liên tục và
 *   phải lặp lại (Spinning/Busy-Wait), gây lãng phí chu kỳ CPU.
 * - `LongAdder` (ra mắt từ Java 8) giải quyết bài toán này bằng kỹ thuật "Phân mảnh ô nhớ" (Striping):
 *   + Bên trong `LongAdder` duy trì một biến `base` và một mảng các ô nhớ động `Cell[] cells`.
 *   + Khi có ít tranh chấp, các luồng cập nhật trực tiếp vào `base`.
 *   + Khi phát hiện tranh chấp cao, mỗi luồng sẽ được băm (hash) vào một phần tử riêng biệt trong `Cell[]`
 *     để thực hiện cộng dồn độc lập. Nhờ đó, các luồng gần như KHÔNG PHẢI CHỜ ĐỢI NHAU.
 *
 * 2. ĐẶC ĐIỂM QUAN TRỌNG VỀ ĐỘ CHÍNH XÁC KHI ĐỌC GIÁ TRỊ CỦA `LongAdder`:
 * -----------------------------------------------------------------------------------------
 * - `LongAdder` tối ưu tuyệt đối cho chiều GHI (Write-Heavy throughput).
 * - Chiều ĐỌC (`.sum()`): Hàm `sum()` sẽ duyệt qua biến `base` và cộng dồn tất cả các phần tử trong `Cell[]`.
 * - LƯU Ý BẮT BUỘC: Khi các luồng vẫn đang ghi dở, `.sum()` KHÔNG đảm bảo trả về một bức ảnh chụp (Snapshot)
 *   nguyên tử tức thời. Do đó:
 *   + CHỈ ĐƯỢC GỌI `.sum()` SAU KHI TOÀN BỘ CÁC LUỒNG ĐÃ HOÀN TẤT VÀ DỪNG GHI (sau khi awaitTermination()).
 *   + Không dùng `LongAdder` nếu hệ thống có nghiệp vụ yêu cầu đọc chính xác tức thì giữa chừng (ví dụ:
 *     kiểm tra số dư tài khoản theo thời gian thực để chặn giao dịch).
 *
 * 3. THIẾT KẾ CẬP NHẬT TRONG BÀI TOÁN:
 * -----------------------------------------------------------------------------------------
 * - `amountByUser` dùng `ConcurrentHashMap<Long, LongAdder>`.
 * - Cập nhật bằng `computeIfAbsent(userId, k -> new LongAdder()).add(amount)`: Tận dụng cơ chế Striping
 *   ngay bên trong từng User, không tạo object thừa và loại bỏ tranh chấp tối đa.
 */
public class Part4c_LongAdder {

    private static final Logger log = LoggerFactory.getLogger(Part4c_LongAdder.class);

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
        log.info("        PHẦN 4c: GIẢI QUYẾT RACE CONDITION BẰNG `LongAdder` (STRIPED CELLS)              ");
        log.info("=========================================================================================");
        log.info("Cấu hình: {} Orders | {} Threads (FixedThreadPool)", totalOrders, THREAD_COUNT);

        log.info("Đang sinh danh sách order...");
        List<Order> orders = OrderGenerator.generate(totalOrders, 100, 200);

        log.info("Bắt đầu xử lý với cơ chế phân mảnh Striping của LongAdder...");
        RunResult result = run(orders);

        printReport(result);
    }

    /**
     * Thực thi xử lý danh sách orders với LongAdder và ConcurrentHashMap.
     */
    public static RunResult run(List<Order> orders) {
        final LongAdder successCount = new LongAdder();
        final LongAdder failedCount = new LongAdder();
        final LongAdder totalAmount = new LongAdder();
        final LongAdder stockExported = new LongAdder();
        final ConcurrentHashMap<Long, LongAdder> amountByUser = new ConcurrentHashMap<>();

        long startTime = System.nanoTime();
        ExecutorService executor = Executors.newFixedThreadPool(THREAD_COUNT);
        List<Future<?>> futures = new ArrayList<>(orders.size());

        try {
            for (Order order : orders) {
                Future<?> future = executor.submit(() -> {
                    boolean ok = OrderProcessor.process(order);
                    if (ok) {
                        successCount.increment();
                        totalAmount.add(order.amount);
                        amountByUser.computeIfAbsent(order.userId, k -> new LongAdder())
                                    .add(order.amount);
                        stockExported.increment();
                    } else {
                        failedCount.increment();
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

        // CHỈ GỌI .sum() SAU KHI TẤT CẢ LUỒNG ĐÃ DỪNG GHI HOÀN TOÀN
        long finalSuccess = successCount.sum();
        long finalFailed = failedCount.sum();
        long finalTotalAmount = totalAmount.sum();
        long finalStockExported = stockExported.sum();
        long userMapTotal = amountByUser.values().stream().mapToLong(LongAdder::sum).sum();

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
        log.info("===== PHẦN 4c - KẾT QUẢ (`LongAdder` + `ConcurrentHashMap`) =====");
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
