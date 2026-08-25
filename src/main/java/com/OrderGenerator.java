package com;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Sinh danh sách order giả lập để dùng chung cho mọi phần bài tập.
 * Tách riêng ra để đảm bảo Phần 1, 2, 3... đều xử lý CÙNG một bộ dữ liệu,
 * giúp so sánh kết quả/tốc độ công bằng.
 */
public class OrderGenerator {

    public static List<Order> generate(int count, int userIdRangeStart, int userIdRangeEnd) {
        List<Order> orders = new ArrayList<>(count);
        ThreadLocalRandom rnd = ThreadLocalRandom.current();
        for (long i = 1; i <= count; i++) {
            long userId = userIdRangeStart + rnd.nextInt(userIdRangeEnd - userIdRangeStart);
            int amount = 50 + rnd.nextInt(950); // amount ngẫu nhiên 50 - 999
            orders.add(new Order(i, userId, amount));
        }
        return orders;
    }
}
