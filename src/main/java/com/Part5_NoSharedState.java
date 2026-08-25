package com;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

/**
 * =========================================================================================
 * PHẦN 5 - THIẾT KẾ KHÔNG DÙNG SHARED STATE (MAP-REDUCE / FORK-JOIN PATTERN)
 * =========================================================================================
 *
 * 1. NGUYÊN LÝ CỐT LÕI: "SHARE MEMORY BY COMMUNICATING, NOT COMMUNICATE BY SHARING MEMORY"
 * -----------------------------------------------------------------------------------------
 * - Ở Phần 4, chúng ta "chấp nhận" Shared State và dùng công cụ (synchronized, Atomic, LongAdder)
 *   để bảo vệ nó. Điều này đòi hỏi chi phí đồng bộ hóa và quản lý lock phức tạp.
 * - Phần 5 đi theo tư duy kiến trúc: LOẠI BỎ HOÀN TOÀN SHARED STATE NGAY TỪ THIẾT KẾ BAN ĐẦU.
 *   + Không có bộ nhớ dùng chung bị ghi đồng thời -> KHÔNG THỂ XẢY RA RACE CONDITION.
 *   + Không cần dùng bất kỳ từ khóa hay lớp đồng bộ nào (`synchronized`, `Atomic*`, `LongAdder`,
 *     `ConcurrentHashMap` đều KHÔNG ĐƯỢC PHÉP XUẤT HIỆN Ở ĐÂY).
 *
 * 2. KIẾN TRÚC FORK - MAP - REDUCE:
 * -----------------------------------------------------------------------------------------
 * - BƯỚC 1 (FORK / CHUNKING): Chia 100.000 order thành N phần đoạn (chunks) độc lập (ví dụ: 10 chunks,
 *   mỗi chunk 10.000 order tương ứng 10 worker threads).
 * - BƯỚC 2 (MAP / CHUNK PROCESSING): Mỗi task chạy độc lập trên 1 thread, xử lý tuần tự trên chunk
 *   của riêng nó. Toàn bộ biến đếm và `Map` đều là LOCAL VARIABLE của riêng task đó (dùng `HashMap` thường).
 *   Khi xử lý xong, đóng gói kết quả vào đối tượng bất biến `ChunkProcessor.ProcessResult`.
 * - BƯỚC 3 (JOIN / REDUCE): Thread chính (Main Thread) thu thập các `Future<ProcessResult>` sau khi
 *   mọi task đã hoàn tất, rồi cộng dồn tuần tự thành kết quả cuối cùng.
 *
 * 3. BẢO ĐẢM HAPPENS-BEFORE TRONG JAVA MEMORY MODEL (JMM):
 * -----------------------------------------------------------------------------------------
 * - JMM quy định: Mọi hành động ghi bộ nhớ trong 1 task con có quan hệ "Happens-Before" với thời điểm
 *   lệnh `Future.get()` trong Main Thread trả về kết quả.
 * - Do đó, Main Thread luôn nhìn thấy đầy đủ, chính xác toàn bộ dữ liệu trong `ProcessResult` mà không
 *   cần bất kỳ cơ chế khóa hay từ khóa `volatile` nào.
 */
public class Part5_NoSharedState {

    private static final Logger log = LoggerFactory.getLogger(Part5_NoSharedState.class);

    private static final int DEFAULT_ORDERS = 100_000;
    private static final int THREAD_COUNT = 10;
    private static final int INITIAL_STOCK = 100_000;

    /**
     * Đối tượng chứa kết quả tổng hợp toàn cục sau bước Reduce ở Main Thread.
     */
    public static class OverallResult {
        public final int totalOrders;
        public final int successCount;
        public final int failedCount;
        public final long totalAmount;
        public final int stockExported;
        public final int stockRemaining;
        public final long userMapTotal;
        public final Map<Long, Long> amountByUser;
        public final double elapsedMs;
        public final boolean isCorrect;
        public final String statusMessage;

        public OverallResult(int totalOrders, int successCount, int failedCount, long totalAmount,
                             int stockExported, int stockRemaining, long userMapTotal,
                             Map<Long, Long> amountByUser, double elapsedMs,
                             boolean isCorrect, String statusMessage) {
            this.totalOrders = totalOrders;
            this.successCount = successCount;
            this.failedCount = failedCount;
            this.totalAmount = totalAmount;
            this.stockExported = stockExported;
            this.stockRemaining = stockRemaining;
            this.userMapTotal = userMapTotal;
            this.amountByUser = amountByUser;
            this.elapsedMs = elapsedMs;
            this.isCorrect = isCorrect;
            this.statusMessage = statusMessage;
        }
    }

    public static void main(String[] args) {
        int totalOrders = DEFAULT_ORDERS;
        int numRuns = 1;

        if (args.length > 0) {
            try {
                totalOrders = Integer.parseInt(args[0]);
            } catch (NumberFormatException ignored) {}
        }
        if (args.length > 1) {
            try {
                numRuns = Integer.parseInt(args[1]);
            } catch (NumberFormatException ignored) {}
        }

        log.info("=========================================================================================");
        log.info("        PHẦN 5: THIẾT KẾ KHÔNG DÙNG SHARED STATE (MAP - REDUCE PATTERN)                  ");
        log.info("=========================================================================================");
        log.info("Cấu hình: {} Orders | {} Threads | {} Chunks | Số lần chạy kiểm thử: {} lần",
                totalOrders, THREAD_COUNT, THREAD_COUNT, numRuns);

        log.info("Đang sinh danh sách order mẫu...");
        List<Order> orders = OrderGenerator.generate(totalOrders, 100, 200);

        if (numRuns == 1) {
            log.info("Bắt đầu xử lý song song không dùng Shared State...");
            OverallResult result = run(orders, THREAD_COUNT);
            printReport(result);
        } else {
            log.info("Bắt đầu chạy kiểm chứng lặp lại {} lần...", numRuns);
            int allCorrect = 0;
            for (int i = 1; i <= numRuns; i++) {
                OverallResult r = run(orders, THREAD_COUNT);
                if (r.isCorrect) allCorrect++;
                log.info("Run #{}: Success={} | Failed={} | Total={} | Time={} ms | {}",
                        String.format("%2d", i), r.successCount, r.failedCount,
                        r.successCount + r.failedCount, String.format("%.2f", r.elapsedMs), r.statusMessage);
            }
            log.info("-----------------------------------------------------------------------------------------");
            log.info("KẾT QUẢ KIỂM CHỨNG: {} / {} lần chạy đạt độ chính xác 100%% tuyệt đối!", allCorrect, numRuns);
            log.info("-----------------------------------------------------------------------------------------");
        }
    }

    /**
     * Thực thi xử lý toàn bộ danh sách đơn hàng theo mô hình Map-Reduce (Không dùng Shared State).
     */
    public static OverallResult run(List<Order> orders, int numThreads) {
        long startTime = System.nanoTime();

        // 1. FORK: Chia 100.000 order thành N chunks
        int total = orders.size();
        int chunkSize = (total + numThreads - 1) / numThreads;
        List<Callable<ChunkProcessor.ProcessResult>> tasks = new ArrayList<>(numThreads);

        for (int i = 0; i < total; i += chunkSize) {
            List<Order> chunkSubList = orders.subList(i, Math.min(i + chunkSize, total));
            tasks.add(() -> ChunkProcessor.processChunk(chunkSubList));
        }

        // 2. MAP: Thực thi các chunk song song trong Thread Pool
        ExecutorService executor = Executors.newFixedThreadPool(numThreads);
        List<Future<ChunkProcessor.ProcessResult>> futures;
        try {
            futures = executor.invokeAll(tasks);
        } catch (InterruptedException e) {
            log.error("Quá trình thực thi bị gián đoạn: {}", e.getMessage());
            Thread.currentThread().interrupt();
            futures = Collections.emptyList();
        } finally {
            ExecutorUtils.shutdown(executor);
        }

        // 3. REDUCE: Thu thập và tổng hợp kết quả TUẦN TỰ ở Thread Chính (Main Thread)
        int finalSuccess = 0;
        int finalFailed = 0;
        long finalTotalAmount = 0;
        int finalStockExported = 0;
        Map<Long, Long> finalUserMap = new HashMap<>();

        for (Future<ChunkProcessor.ProcessResult> future : futures) {
            try {
                ChunkProcessor.ProcessResult result = future.get();
                finalSuccess += result.successCount;
                finalFailed += result.failedCount;
                finalTotalAmount += result.totalAmount;
                finalStockExported += result.stockExportedInThisChunk;

                result.amountByUser.forEach((userId, amount) ->
                    finalUserMap.merge(userId, amount, Long::sum)
                );
            } catch (InterruptedException | ExecutionException e) {
                log.error("Lỗi khi lấy kết quả từ task chunk: {}", e.getMessage());
            }
        }

        long endTime = System.nanoTime();
        double elapsedMs = (endTime - startTime) / 1_000_000.0;

        long userMapTotal = finalUserMap.values().stream().mapToLong(Long::longValue).sum();
        int totalProcessed = finalSuccess + finalFailed;
        boolean isCorrect = (totalProcessed == orders.size())
                && (userMapTotal == finalTotalAmount)
                && (finalStockExported <= INITIAL_STOCK);

        String statusMsg = isCorrect ? "OK - Kết quả chính xác 100%" : "LỖI - Bất thường dữ liệu";

        return new OverallResult(orders.size(), finalSuccess, finalFailed, finalTotalAmount,
                finalStockExported, INITIAL_STOCK - finalStockExported, userMapTotal,
                finalUserMap, elapsedMs, isCorrect, statusMsg);
    }

    private static void printReport(OverallResult r) {
        log.info("");
        log.info("===== PHẦN 5 - KẾT QUẢ (NO SHARED STATE - MAP/REDUCE) =====");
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
        log.info("Tổng tiền theo userId (top 5 hiển thị):");
        ReportPrinter.printAmountByUser(r.amountByUser);
    }
}
