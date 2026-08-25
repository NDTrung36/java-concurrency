package com;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Tiện ích xử lý một chunk đơn hàng theo mô hình No-Shared-State.
 * Dùng chung cho Part5 (NoSharedState) và Part6 (ThreadPoolExecutor).
 *
 * Toàn bộ biến đếm và Map đều là biến cục bộ (Local Variables) của riêng chunk —
 * không có Shared State, không có Race Condition.
 */
public class ChunkProcessor {

    private ChunkProcessor() {}

    /**
     * Kết quả xử lý của MỘT CHUNK (Immutable Object).
     * Hoàn toàn độc lập, không chia sẻ với bất kỳ chunk hay task nào khác.
     */
    public static class ProcessResult {
        public final int successCount;
        public final int failedCount;
        public final long totalAmount;
        public final Map<Long, Long> amountByUser;
        public final int stockExportedInThisChunk;

        public ProcessResult(int successCount, int failedCount, long totalAmount,
                             Map<Long, Long> amountByUser, int stockExportedInThisChunk) {
            this.successCount = successCount;
            this.failedCount = failedCount;
            this.totalAmount = totalAmount;
            this.amountByUser = Collections.unmodifiableMap(amountByUser);
            this.stockExportedInThisChunk = stockExportedInThisChunk;
        }
    }

    /**
     * Xử lý một danh sách con (chunk) các Order hoàn toàn cục bộ.
     * Mọi biến đều nằm trên Stack frame của thread thực thi — KHÔNG CÓ SHARED STATE.
     *
     * @param chunk       Danh sách con các Order cần xử lý.
     * @param failureRate Xác suất thất bại trong khoảng [0.0, 1.0].
     * @return ProcessResult chứa kết quả tổng hợp của chunk này.
     */
    public static ProcessResult processChunk(List<Order> chunk, double failureRate) {
        int localSuccess = 0;
        int localFailed = 0;
        long localAmount = 0;
        int localStockExported = 0;
        Map<Long, Long> localUserMap = new HashMap<>();

        for (Order order : chunk) {
            boolean ok = OrderProcessor.process(order, failureRate);
            if (ok) {
                localSuccess++;
                localAmount += order.amount;
                localUserMap.merge(order.userId, (long) order.amount, Long::sum);
                localStockExported++;
            } else {
                localFailed++;
            }
        }

        return new ProcessResult(localSuccess, localFailed, localAmount, localUserMap, localStockExported);
    }

    /**
     * Xử lý một chunk với tỷ lệ thất bại mặc định (5%).
     *
     * @param chunk Danh sách con các Order cần xử lý.
     * @return ProcessResult chứa kết quả tổng hợp của chunk này.
     */
    public static ProcessResult processChunk(List<Order> chunk) {
        return processChunk(chunk, OrderProcessor.DEFAULT_FAILURE_RATE);
    }
}
