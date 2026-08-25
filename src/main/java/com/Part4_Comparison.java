package com;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.DoubleSummaryStatistics;
import java.util.List;

/**
 * =========================================================================================
 * PHẦN 4 - BẢNG SO SÁNH HIỆU NĂNG & ĐỘ CHÍNH XÁC CỦA 3 PHƯƠNG PHÁP
 * =========================================================================================
 *
 * File điều phối chạy cả 3 phương pháp trên CÙNG MỘT BỘ DỮ LIỆU ĐƠN HÀNG:
 *   1. `synchronized` (Khóa độc quyền Monitor Lock)
 *   2. `AtomicInteger` / `AtomicLong` (Non-blocking CAS)
 *   3. `LongAdder` (Striped Cell Array)
 */
public class Part4_Comparison {

    private static final Logger log = LoggerFactory.getLogger(Part4_Comparison.class);

    private static final int DEFAULT_RUNS = 5;
    private static final int DEFAULT_ORDERS = 10_000;

    static class MethodStats {
        final String name;
        int correctCount = 0;
        final List<Double> times = new ArrayList<>();

        MethodStats(String name) {
            this.name = name;
        }

        void record(boolean isCorrect, double elapsedMs) {
            if (isCorrect) correctCount++;
            times.add(elapsedMs);
        }

        double getAvgTime() {
            return times.stream().mapToDouble(Double::doubleValue).average().orElse(0.0);
        }

        double getMinTime() {
            return times.stream().mapToDouble(Double::doubleValue).min().orElse(0.0);
        }

        double getMaxTime() {
            return times.stream().mapToDouble(Double::doubleValue).max().orElse(0.0);
        }
    }

    public static void main(String[] args) {
        int numRuns = DEFAULT_RUNS;
        int totalOrders = DEFAULT_ORDERS;

        if (args.length > 0) {
            try {
                numRuns = Integer.parseInt(args[0]);
            } catch (NumberFormatException ignored) {}
        }
        if (args.length > 1) {
            try {
                totalOrders = Integer.parseInt(args[1]);
            } catch (NumberFormatException ignored) {}
        }

        log.info("=========================================================================================");
        log.info("     PHẦN 4: SO SÁNH 3 PHƯƠNG PHÁP XỬ LÝ RACE CONDITION (ĐỒNG BỘ ĐA LUỒNG)               ");
        log.info("=========================================================================================");
        log.info("Cấu hình: {} Orders | 10 Threads | Mỗi phương pháp chạy: {} lần", totalOrders, numRuns);

        log.info("Đang sinh danh sách Order mẫu dùng chung...");
        List<Order> sharedOrders = OrderGenerator.generate(totalOrders, 100, 200);
        log.info("Sinh xong dữ liệu. Bắt đầu đo kiểm...");

        MethodStats syncStats = new MethodStats("synchronized");
        MethodStats atomicStats = new MethodStats("Atomic (CAS)");
        MethodStats adderStats = new MethodStats("LongAdder (Striping)");

        // 1. Chạy phương pháp synchronized
        log.info(">> Đang chạy thử nghiệm 1/3: `synchronized`...");
        for (int i = 1; i <= numRuns; i++) {
            Part4a_Synchronized.RunResult r = Part4a_Synchronized.run(sharedOrders);
            syncStats.record(r.isCorrect, r.elapsedMs);
            log.info("   [synchronized] Lần {}/{}: {} ms | {}",
                    i, numRuns, String.format("%.2f", r.elapsedMs), r.statusMessage);
        }

        // 2. Chạy phương pháp Atomic*
        log.info(">> Đang chạy thử nghiệm 2/3: `AtomicInteger / AtomicLong`...");
        for (int i = 1; i <= numRuns; i++) {
            Part4b_Atomic.RunResult r = Part4b_Atomic.run(sharedOrders);
            atomicStats.record(r.isCorrect, r.elapsedMs);
            log.info("   [Atomic]       Lần {}/{}: {} ms | {}",
                    i, numRuns, String.format("%.2f", r.elapsedMs), r.statusMessage);
        }

        // 3. Chạy phương pháp LongAdder
        log.info(">> Đang chạy thử nghiệm 3/3: `LongAdder`...");
        for (int i = 1; i <= numRuns; i++) {
            Part4c_LongAdder.RunResult r = Part4c_LongAdder.run(sharedOrders);
            adderStats.record(r.isCorrect, r.elapsedMs);
            log.info("   [LongAdder]    Lần {}/{}: {} ms | {}",
                    i, numRuns, String.format("%.2f", r.elapsedMs), r.statusMessage);
        }

        printComparisonTable(numRuns, syncStats, atomicStats, adderStats);
//        printDeepAnalysis();
    }

    private static void printComparisonTable(int totalRuns, MethodStats sync, MethodStats atomic, MethodStats adder) {
        log.info("");
        log.info("=========================================================================================");
        log.info("                        BẢNG TỔNG HỢP SO SÁNH KẾT QUẢ                                    ");
        log.info("=========================================================================================");
        log.info("+------------------------+------------------+--------------------+--------------------------+");
        log.info("| Phương pháp            | Số lần đúng / N  | Thời gian TB (ms)  | Thời gian min-max (ms)   |");
        log.info("+------------------------+------------------+--------------------+--------------------------+");

        printRow(sync, totalRuns);
        printRow(atomic, totalRuns);
        printRow(adder, totalRuns);

        log.info("+------------------------+------------------+--------------------+--------------------------+");
    }

    private static void printRow(MethodStats stats, int totalRuns) {
        String accuracy = String.format("%d / %d (%.0f%%)", stats.correctCount, totalRuns,
                (stats.correctCount * 100.0) / totalRuns);
        String avgTime = String.format("%.2f ms", stats.getAvgTime());
        String minMax = String.format("%.2f - %.2f ms", stats.getMinTime(), stats.getMaxTime());

        log.info(String.format("| %-22s | %-16s | %-18s | %-24s |",
                stats.name, accuracy, avgTime, minMax));
    }

//    private static void printDeepAnalysis() {
//        log.info("");
//        log.info("=========================================================================================");
//        log.info("                           NHẬN XÉT & PHÂN TÍCH CHUYÊN SÂU                               ");
//        log.info("=========================================================================================");
//        log.info("1. VỀ ĐỘ CHÍNH XÁC:");
//        log.info("   - Cả 3 phương pháp đều đạt độ chính xác TUYỆT ĐỐI 100% (successCount + failedCount = total).");
//        log.info("   - Đã loại bỏ hoàn toàn hiện tượng Lost Update và lỗi dữ liệu trên HashMap.");
//        log.info("");
//        log.info("2. VỀ THỜI GIAN THỰC THI (TẠI SAO 3 CÁCH KHÔNG CHÊNH LỆCH QUÁ LỚN TRONG BÀI NÀY?):");
//        log.info("   - Trong bài toán này, mỗi order mô phỏng độ trễ I/O bằng `Thread.sleep(10)` (~10ms).");
//        log.info("   - Điểm nghẽn thời gian (Bottleneck) chiếm 99% là thời gian chờ I/O (10ms/order),");
//        log.info("     trong khi thời gian tranh chấp Lock/CAS chỉ tốn vài nano-giây.");
//        log.info("   - NẾU BÀI TOÁN LÀ CPU-BOUND (không sleep, chỉ tính toán thuần túy với hàng triệu task/giây)");
//        log.info("     và số thread lớn (> 64 threads):");
//        log.info("     -> `LongAdder` sẽ vượt trội hoàn toàn so với `AtomicLong` và `synchronized`");
//        log.info("        nhờ cơ chế phân mảnh Cells loại bỏ xung đột.");
//        log.info("=========================================================================================");
//    }
}
