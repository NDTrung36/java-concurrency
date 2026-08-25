package com;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;

/**
 * Tiện ích in report cho các bài tập đa luồng.
 * Tập trung logic hiển thị kết quả tái sử dụng cho tất cả các Part.
 */
public class ReportPrinter {

    private static final Logger log = LoggerFactory.getLogger(ReportPrinter.class);

    private ReportPrinter() {}

    /**
     * In danh sách tổng tiền theo userId từ Map, giới hạn số dòng hiển thị.
     *
     * @param amountByUser Map userId -> tổng tiền.
     * @param limit        Số dòng tối đa hiển thị.
     */
    public static void printAmountByUser(Map<Long, Long> amountByUser, int limit) {
        amountByUser.entrySet().stream()
                .limit(limit)
                .forEach(e -> log.info("  userId={} -> {}", e.getKey(), e.getValue()));
    }

    /**
     * In tối đa 5 dòng tổng tiền theo userId.
     *
     * @param amountByUser Map userId -> tổng tiền.
     */
    public static void printAmountByUser(Map<Long, Long> amountByUser) {
        printAmountByUser(amountByUser, 5);
    }
}
