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
 * PHẦN 3 - TÌM VÀ CHỨNG MINH RACE CONDITION TRONG ĐA LUỒNG (JAVA)
 * =========================================================================================
 *
 * 1. TẠI SAO `count++` HOẶC `totalAmount += amount` KHÔNG PHẢI LÀ THAO TÁC NGUYÊN TỬ (ATOMIC)?
 * -----------------------------------------------------------------------------------------
 * Trong Java, phép toán `count++` nhìn như 1 câu lệnh đơn giản, nhưng ở tầng bytecode/CPU
 * nó thực chất bao gồm 3 bước riêng biệt:
 *    Bước 1 (READ)  : Đọc giá trị hiện tại của `count` từ bộ nhớ chính (Main Memory/Heap) vào CPU Register.
 *    Bước 2 (MODIFY): Tăng giá trị trong thanh ghi lên 1 (count + 1).
 *    Bước 3 (WRITE) : Ghi giá trị mới từ thanh ghi trở lại bộ nhớ chính.
 *
 * Khi nhiều luồng (threads) chạy song song và xen kẽ (Interleaving), kịch bản "Lost Update" sẽ xảy ra:
 *
 * TIMELINE MINH HỌA HIỆN TƯỢNG LOST UPDATE GIỮA 2 THREAD:
 * +------+--------------------------------+--------------------------------+-----------------------+
 * | Time | Thread A                       | Thread B                       | Shared Memory `count` |
 * +------+--------------------------------+--------------------------------+-----------------------+
 * | T1   | READ: đọc count = 100          | (đang chờ)                     | 100                   |
 * | T2   | (bị CPU preempt / context switch)| READ: đọc count = 100          | 100                   |
 * | T3   | MODIFY: tính 100 + 1 = 101     | (đang chờ)                     | 100                   |
 * | T4   | (chờ)                          | MODIFY: tính 100 + 1 = 101     | 100                   |
 * | T5   | WRITE: ghi count = 101         | (chờ)                          | 101                   |
 * | T6   | (hoàn thành)                   | WRITE: ghi count = 101 (ĐÈ LÊN)| 101 (MẤT 1 LẦN TĂNG!) |
 * +------+--------------------------------+--------------------------------+-----------------------+
 * => Cả 2 thread đều xử lý thành công 1 order, đáng lẽ `count` phải là 102, nhưng kết quả chỉ là 101.
 *
 * 2. TẠI SAO `HashMap` KHÔNG AN TOÀN TRONG ĐA LUỒNG (THREAD-SAFE)?
 * -----------------------------------------------------------------------------------------
 * - `HashMap` lưu dữ liệu dạng mảng các bucket (bảng băm). Khi gọi `amountByUser.merge()`:
 *   + Nhiều luồng có thể cùng băm vào 1 bucket (hash collision) và cùng chèn Node vào danh sách liên kết.
 *     Luồng này có thể ghi đè con trỏ `next` của luồng kia, dẫn đến mất dữ liệu hoặc hỏng cấu trúc bucket.
 *   + Khi kích thước map vượt ngưỡng tải (load factor), `HashMap` sẽ thực hiện resize (rehash).
 *     Nhiều luồng cùng resize đồng thời có thể gây lỗi corrupt bộ nhớ, mất dữ liệu, hoặc trong các
 *     phiên bản Java cũ có thể tạo vòng lặp vô hạn (infinite loop).
 *
 * 3. MỤC TIÊU CỦA PHẦN 3:
 * -----------------------------------------------------------------------------------------
 * - Chạy N lần trên CÙNG 1 DANH SÁCH ORDER để chứng minh sự bất ổn định của code khi có shared state.
 * - Phát hiện dấu hiệu Race Condition:
 *   a) `successCount + failedCount != tổng số order` (chắc chắn do Lost Update).
 *   b) `sum(amountByUser.values()) != totalAmount` (do HashMap bị xung đột cập nhật).
 *   c) `stockExported` vượt giới hạn kho hoặc sai lệch do Check-Then-Act không nguyên tử.
 * - LƯU Ý: KHÔNG DÙNG synchronized, Atomic*, LongAdder, ConcurrentHashMap ở file này
 *   (phần giải quyết để dành cho Phần 4).
 */
public class Part3_RaceConditionDemo {

    private static final Logger log = LoggerFactory.getLogger(Part3_RaceConditionDemo.class);

    private static final int DEFAULT_RUNS = 3;
    private static final int TOTAL_ORDERS = 100_000;
    private static final int THREAD_COUNT = 10;
    private static final int INITIAL_STOCK = 100_000;

    /**
     * Chứa Shared State của một lượt chạy.
     * CỐ Ý dùng các biến thường (non-volatile, non-atomic, HashMap thường)
     * để chứng minh Race Condition khi chia sẻ giữa các luồng.
     */
    static class RunContext {
        int successCount = 0;
        int failedCount = 0;
        long totalAmount = 0;
        int stockExported = 0;
        final Map<Long, Long> amountByUser = new HashMap<>();
    }

    /**
     * Kết quả tổng hợp sau một lần chạy.
     */
    static class RunResult {
        final int runNumber;
        final int successCount;
        final int failedCount;
        final int totalProcessed;
        final long totalAmount;
        final long userMapTotalAmount;
        final int stockExported;
        final double elapsedMs;
        final boolean raceDetected;
        final List<String> raceReasons;

        public RunResult(int runNumber, int successCount, int failedCount, int totalProcessed,
                         long totalAmount, long userMapTotalAmount, int stockExported,
                         double elapsedMs, boolean raceDetected, List<String> raceReasons) {
            this.runNumber = runNumber;
            this.successCount = successCount;
            this.failedCount = failedCount;
            this.totalProcessed = totalProcessed;
            this.totalAmount = totalAmount;
            this.userMapTotalAmount = userMapTotalAmount;
            this.stockExported = stockExported;
            this.elapsedMs = elapsedMs;
            this.raceDetected = raceDetected;
            this.raceReasons = raceReasons;
        }
    }

    public static void main(String[] args) {
        int numRuns = DEFAULT_RUNS;
        int totalOrders = TOTAL_ORDERS;

        if (args.length > 0) {
            try {
                numRuns = Integer.parseInt(args[0]);
            } catch (NumberFormatException e) {
                log.warn("Tham số không hợp lệ, dùng số lần chạy mặc định: {}", DEFAULT_RUNS);
            }
        }
        if (args.length > 1) {
            try {
                totalOrders = Integer.parseInt(args[1]);
            } catch (NumberFormatException ignored) {}
        }

        log.info("=========================================================================================");
        log.info("          PHẦN 3: DEMO & CHỨNG MINH RACE CONDITION TRONG ĐA LUỒNG JAVA                   ");
        log.info("=========================================================================================");
        log.info("Cấu hình: {} Orders | {} Threads | Số lần chạy test: {} lần", totalOrders, THREAD_COUNT, numRuns);

        log.info("Đang sinh danh sách Order mẫu dùng chung...");
        List<Order> orders = OrderGenerator.generate(totalOrders, 100, 200);
        log.info("Sinh xong. Bắt đầu thực thi các lần chạy để thu thập dữ liệu...");

        List<RunResult> results = new ArrayList<>(numRuns);

        printTableHeader();

        for (int i = 1; i <= numRuns; i++) {
            RunResult result = runOnce(orders, i);
            results.add(result);
            printTableRow(result, totalOrders);
        }

        printTableFooter();
        printAnalysisSummary(results, numRuns, orders.size());
    }

    /**
     * Thực thi 1 lần chạy với FixedThreadPool(10), chia sẻ biến trạng thái (shared state)
     * giữa các luồng mà không có cơ chế đồng bộ hóa.
     */
    public static RunResult runOnce(List<Order> orders, int runIndex) {
        RunContext context = new RunContext();
        long startTime = System.nanoTime();

        ExecutorService executor = Executors.newFixedThreadPool(THREAD_COUNT);
        List<Future<?>> futures = new ArrayList<>(orders.size());

        try {
            for (Order order : orders) {
                Future<?> future = executor.submit(() -> {
                    boolean ok = OrderProcessor.process(order);
                    if (ok) {
                        // TODO: [RACE CONDITION 1] Lost update khi nhiều thread cùng đọc-sửa-ghi biến count++
                        context.successCount++;
                        // TODO: [RACE CONDITION 2] Lost update khi cộng dồn totalAmount += amount
                        context.totalAmount += order.amount;
                        // TODO: [RACE CONDITION 3] HashMap.merge không đồng bộ, dễ mất dữ liệu hoặc hỏng bucket
                        try {
                            context.amountByUser.merge(order.userId, (long) order.amount, Long::sum);
                        } catch (Exception ignored) {
                            // Bỏ qua ngoại lệ nếu có lỗi do xung đột cấu trúc HashMap trong lúc chạy
                        }
                        // TODO: [RACE CONDITION 4] Check-Then-Act không nguyên tử
                        if (context.stockExported < INITIAL_STOCK) {
                            context.stockExported++;
                        }
                    } else {
                        // TODO: [RACE CONDITION 1] Lost update khi nhiều thread cùng tăng failedCount++
                        context.failedCount++;
                    }
                });
                futures.add(future);
            }

            ExecutorUtils.awaitAll(futures);

        } catch (InterruptedException e) {
            log.warn("Lần chạy {} bị ngắt: {}", runIndex, e.getMessage());
            Thread.currentThread().interrupt();
        } finally {
            ExecutorUtils.shutdown(executor);
        }

        long endTime = System.nanoTime();
        double elapsedMs = (endTime - startTime) / 1_000_000.0;

        long userMapTotal = context.amountByUser.values().stream().mapToLong(Long::longValue).sum();
        int totalProcessed = context.successCount + context.failedCount;

        List<String> raceReasons = new ArrayList<>();
        if (totalProcessed != orders.size()) {
            int diff = orders.size() - totalProcessed;
            raceReasons.add(String.format("Lost Update số đếm: %d + %d = %d (mất %d updates)",
                    context.successCount, context.failedCount, totalProcessed, diff));
        }
        if (userMapTotal != context.totalAmount) {
            raceReasons.add(String.format("Sai lệch HashMap: sum(userMap)=%d != totalAmount=%d (lệch %d)",
                    userMapTotal, context.totalAmount, Math.abs(userMapTotal - context.totalAmount)));
        }
        if (context.stockExported > INITIAL_STOCK) {
            raceReasons.add(String.format("Xuất kho vượt mức: %d > %d", context.stockExported, INITIAL_STOCK));
        }

        boolean hasRace = !raceReasons.isEmpty();

        return new RunResult(runIndex, context.successCount, context.failedCount, totalProcessed,
                context.totalAmount, userMapTotal, context.stockExported, elapsedMs, hasRace, raceReasons);
    }

    private static void printTableHeader() {
        log.info("+------+--------------+-------------+-----------------------+------------------+---------------+----------------------------+");
        log.info("| Run# | Thành công   | Thất bại    | Tổng (Success+Failed) | Tổng tiền (VNĐ)  | Thời gian(ms) | Trạng thái kiểm tra        |");
        log.info("+------+--------------+-------------+-----------------------+------------------+---------------+----------------------------+");
    }

    private static void printTableRow(RunResult r, int expectedOrders) {
        String totalCol = r.totalProcessed != expectedOrders
                ? String.format("%d (MẤT %d)", r.totalProcessed, expectedOrders - r.totalProcessed)
                : String.format("%d", r.totalProcessed);
        String statusCol = r.raceDetected ? ">>> RACE DETECTED <<<" : "OK (không lộ rõ)";

        log.info(String.format("| %4d | %12d | %11d | %21s | %16d | %13.2f | %-26s |",
                r.runNumber, r.successCount, r.failedCount, totalCol,
                r.totalAmount, r.elapsedMs, statusCol));
    }

    private static void printTableFooter() {
        log.info("+------+--------------+-------------+-----------------------+------------------+---------------+----------------------------+");
    }

    private static void printAnalysisSummary(List<RunResult> results, int totalRuns, int expectedOrders) {
        long raceCount = results.stream().filter(r -> r.raceDetected).count();
        double raceRate = (raceCount * 100.0) / totalRuns;

        log.info("");
        log.info("=========================================================================================");
        log.info("                                TỔNG KẾT & PHÂN TÍCH PHẦN 3                              ");
        log.info("=========================================================================================");
        log.info("- Tổng số lần chạy thử nghiệm: {} lần", totalRuns);
        log.info("- Số lần phát hiện Race Condition: {} / {} lần ({}%)",
                raceCount, totalRuns, String.format("%.1f", raceRate));

        if (raceCount > 0) {
            log.info("[!] CÁC DẤU HIỆU BẤT THƯỜNG ĐÃ ĐƯỢC CHỨNG MINH QUA DỮ LIỆU THỰC TẾ:");
            for (RunResult r : results) {
                if (r.raceDetected) {
                    log.info("  * Lần chạy #{}:", r.runNumber);
                    for (String reason : r.raceReasons) {
                        log.info("      - {}", reason);
                    }
                }
            }
        } else {
            log.info("[*] GHI CHÚ QUAN TRỌNG VỀ ĐẶC TÍNH CỦA RACE CONDITION:");
            log.info("  Không phát hiện sai lệch KHÔNG CÓ NGHĨA là code không có lỗi.");
            log.info("  Race Condition phụ thuộc vào Thread Scheduler của OS, độ tải CPU và timing window.");
            log.info("  Về mặt lý thuyết, `count++` và `HashMap.merge()` khi không đồng bộ CHẮC CHẮN không an toàn.");
            log.info("  -> Hãy thử tăng số lần chạy N hoặc tăng số lượng thread để tăng xác suất quan sát lỗi.");
        }

        log.info("[>>] HƯỚNG GIẢI QUYẾT CHO PHẦN 4:");
        log.info("  1. Dùng từ khóa `synchronized` (Mutex / Monitor lock).");
        log.info("  2. Dùng các lớp Atomic (`AtomicInteger`, `AtomicLong`).");
        log.info("  3. Dùng `LongAdder` / `ConcurrentHashMap` để tối ưu thông lượng dưới áp lực tranh chấp cao.");
        log.info("=========================================================================================");
    }
}
