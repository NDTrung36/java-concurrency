package com;

/**
 * Order: đại diện cho một đơn hàng.
 * Immutable (final fields) -> an toàn khi chia sẻ giữa nhiều thread
 * vì không thread nào có thể sửa đổi nó sau khi tạo.
 */
public class Order {
    public final long id;
    public final long userId;
    public final int amount;

    public Order(long id, long userId, int amount) {
        this.id = id;
        this.userId = userId;
        this.amount = amount;
    }

    @Override
    public String toString() {
        return "Order{id=" + id + ", userId=" + userId + ", amount=" + amount + "}";
    }
}
