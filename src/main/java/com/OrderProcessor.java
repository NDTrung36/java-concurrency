package com;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.ThreadLocalRandom;

/**
 * Tiện ích mô phỏng xử lý một Order (I/O latency + xác suất thất bại).
 * Tách riêng để tái sử dụng cho tất cả các Part trong bài tập.
 */
public class OrderProcessor {

    private static final Logger log = LoggerFactory.getLogger(OrderProcessor.class);

    /** Tỷ lệ thất bại mặc định: 5%. */
    public static final double DEFAULT_FAILURE_RATE = 0.05;

    /**
     * Mô phỏng xử lý 1 order với tỷ lệ thất bại tùy chỉnh.
     * Sleep 10ms giả lập độ trễ I/O (gọi DB, gọi API...).
     *
     * @param order       Order cần xử lý.
     * @param failureRate Xác suất thất bại trong khoảng [0.0, 1.0].
     * @return true nếu xử lý thành công, false nếu thất bại.
     */
    public static boolean process(Order order, double failureRate) {
        try {
            Thread.sleep(10);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        boolean success = ThreadLocalRandom.current().nextDouble() >= failureRate;
        // DEBUG: Log từng order — ẩn mặc định ở INFO level, bật bằng cách đổi root level=DEBUG trong logback.xml
        log.debug("[{}] Xử lý {} -> {}", Thread.currentThread().getName(), order,
                success ? "THÀNH CÔNG" : "THẤT BẠI");
        return success;
    }

    /**
     * Mô phỏng xử lý 1 order với tỷ lệ thất bại mặc định (5%).
     *
     * @param order Order cần xử lý.
     * @return true nếu xử lý thành công, false nếu thất bại.
     */
    public static boolean process(Order order) {
        return process(order, DEFAULT_FAILURE_RATE);
    }
}
