package com;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * PHẦN 1 - Xử lý toàn bộ order bằng 1 thread duy nhất (tuần tự).
 *
 * Vì chỉ có 1 thread chạy, mọi biến đếm là local variable bình thường,
 * KHÔNG có race condition. Đây là baseline (chuẩn đối chiếu) về mặt:
 *   - kết quả đúng (successCount + failedCount = tổng số order)
 *   - thời gian xử lý (để so sánh với Phần 2 dùng thread pool)
 */
public class Part1_SingleThread {

    private static final Logger log = LoggerFactory.getLogger(Part1_SingleThread.class);

    private static final int TOTAL_ORDERS = 1_000;
    private static final int INITIAL_STOCK = 1_000;

    public static void main(String[] args) throws InterruptedException {
        List<Order> orders = OrderGenerator.generate(TOTAL_ORDERS, 100, 200);

        long startTime = System.nanoTime();

        int successCount = 0;
        int failedCount = 0;
        long totalAmount = 0;
        int stockExported = 0;
        Map<Long, Long> amountByUser = new HashMap<>();

        for (Order order : orders) {
            boolean ok = OrderProcessor.process(order);
            if (ok) {
                successCount++;
                totalAmount += order.amount;
                amountByUser.merge(order.userId, (long) order.amount, Long::sum);

                // Chỉ xuất kho nếu còn hàng
                if (stockExported < INITIAL_STOCK) {
                    stockExported++;
                }
            } else {
                failedCount++;
            }
        }

        long endTime = System.nanoTime();
        double elapsedMs = (endTime - startTime) / 1_000_000.0;

        printReport(orders.size(), successCount, failedCount, totalAmount,
                stockExported, INITIAL_STOCK - stockExported, amountByUser, elapsedMs);
    }

    private static void printReport(int total, int success, int failed, long totalAmount,
                                     int stockExported, int stockRemaining,
                                     Map<Long, Long> amountByUser, double elapsedMs) {
        log.info("===== PHẦN 1 - KẾT QUẢ (1 THREAD) =====");
        log.info("Tổng số order        : {}", total);
        log.info("Thành công            : {}", success);
        log.info("Thất bại               : {}", failed);
        log.info("Tổng tiền thành công   : {}", totalAmount);
        log.info("Xuất kho thành công    : {}", stockExported);
        log.info("Còn lại trong kho      : {}", stockRemaining);
        log.info("Thời gian xử lý (ms)   : {}", elapsedMs);
        log.info("Tổng tiền theo userId (top 5 hiển thị):");
        ReportPrinter.printAmountByUser(amountByUser);
    }
}
