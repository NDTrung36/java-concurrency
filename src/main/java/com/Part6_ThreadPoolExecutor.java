package com;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionHandler;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * =========================================================================================
 * PHẦN 6 - THIẾT KẾ & TÙY CHỈNH THREADPOOLEXECUTOR NÂNG CAO
 * =========================================================================================
 *
 * 1. TẠI SAO CẦN TỰ CẤU HÌNH ThreadPoolExecutor THAY VÌ DÙNG Executors.newFixedThreadPool()?
 * -----------------------------------------------------------------------------------------
 * - `Executors.newFixedThreadPool(n)` ngầm sử dụng `LinkedBlockingQueue` với dung lượng KHÔNG GIỚI HẠN
 *   (`Integer.MAX_VALUE`). Trong hệ thống thực tế khi request tràn về ồ ạt, queue phình to không kiểm soát
 *   dẫn đến cạn kiệt bộ nhớ Heap và gây sập ứng dụng với lỗi `OutOfMemoryError` (OOM).
 * - Sử dụng trực tiếp `ThreadPoolExecutor` cho phép ta:
 *   + Giới hạn kích thước hàng đợi (`ArrayBlockingQueue(1000)`) để bảo vệ RAM.
 *   + Cấu hình co giãn luồng (`corePoolSize` -> `maximumPoolSize`).
 *   + Tự động thu hồi luồng rảnh rỗi (`keepAliveTime`).
 *   + Chọn chính sách xử lý quá tải thông minh (`CallerRunsPolicy` - Backpressure tự nhiên).
 *
 * 2. TRÌNH TỰ 4 BƯỚC QUYẾT ĐỊNH CỦA ThreadPoolExecutor KHI CÓ TASK MỚI:
 * -----------------------------------------------------------------------------------------
 *   [Task mới submit]
 *          |
 *          v
 *   (1) Số thread hiện tại < corePoolSize?
 *          |---> [YES] Tạo Thread MỚI để xử lý ngay (kể cả có thread khác đang rảnh).
 *          |---> [NO]
 *                  v
 *          (2) Hàng đợi workQueue còn chỗ trống?
 *                  |---> [YES] Đẩy task vào workQueue để chờ worker lấy ra.
 *                  |---> [NO] (Queue đã ĐẦY!)
 *                          v
 *                  (3) Số thread hiện tại < maximumPoolSize?
 *                          |---> [YES] Tạo thêm Thread MỚI (vượt core) để xử lý task ngay.
 *                          |---> [NO] (Cả Pool và Queue đều QUÁ TẢI!)
 *                                  v
 *                          (4) Kích hoạt `RejectedExecutionHandler` (CallerRunsPolicy).
 *
 * 3. CƠ CHẾ CỦA CallerRunsPolicy (ĐIỀU TIẾT TẢI TỰ NHIÊN / BACKPRESSURE):
 * -----------------------------------------------------------------------------------------
 * - Khi Queue đầy và Pool đạt `maximumPoolSize`, task mới sẽ KHÔNG bị vứt bỏ (như DiscardPolicy)
 *   và KHÔNG ném lỗi sập hệ thống (như AbortPolicy).
 * - Thay vào đó, CHÍNH LUỒNG ĐANG GỌI `submit()` (ví dụ: Main Thread) sẽ bị bắt dừng lại và
 *   TỰ MÌNH THỰC THI TASK ĐÓ ngay tại chỗ.
 * - Hiệu ứng: Trong lúc Main Thread bận chạy task, nó KHÔNG THỂ submit thêm task mới -> Tốc độ
 *   nạp việc vào hệ thống tự động chậm lại, tạo thời gian cho các worker thread giải tỏa bớt Queue!
 */
public class Part6_ThreadPoolExecutor {

    private static final Logger log = LoggerFactory.getLogger(Part6_ThreadPoolExecutor.class);

    // Cấu hình chuẩn theo đề bài
    private static final int CORE_POOL_SIZE = 10;
    private static final int MAXIMUM_POOL_SIZE = 20;
    private static final long KEEP_ALIVE_TIME = 60L;
    private static final TimeUnit TIME_UNIT = TimeUnit.SECONDS;
    private static final int QUEUE_CAPACITY = 1000;

    private static final int TOTAL_ORDERS = 100_000;
    private static final int INITIAL_STOCK = 100_000;

    public static void main(String[] args) {
        int totalOrders = TOTAL_ORDERS;
        if (args.length > 0) {
            try {
                totalOrders = Integer.parseInt(args[0]);
            } catch (NumberFormatException ignored) {}
        }

        log.info("=========================================================================================");
        log.info("          PHẦN 6: TÙY CHỈNH ThreadPoolExecutor & QUẢN LÝ TẢI CHUYÊN SÂU                  ");
        log.info("=========================================================================================");

        // KỊCH BẢN 1: Cưỡng bức làm tràn Queue để chứng minh trực quan CallerRunsPolicy
        demonstrateQueueSaturation();

        log.info("-----------------------------------------------------------------------------------------");
        log.info(">> CHUYỂN SANG KỊCH BẢN CHÍNH: Xử lý {} Orders với ThreadPoolExecutor (10/20/1000)", totalOrders);
        log.info("-----------------------------------------------------------------------------------------");

        // KỊCH BẢN 2: Xử lý đơn hàng theo cấu hình chính thức của đề bài
        runMainScenario(totalOrders);
    }

    /**
     * KỊCH BẢN DEMO: Thu nhỏ cấu hình (Core=2, Max=4, Queue=10) và dồn 30 task nhanh
     * để chứng minh từng giai đoạn: Core đầy -> Queue đầy -> Mở rộng tới Max -> CallerRunsPolicy kích hoạt trên [main].
     */
    public static void demonstrateQueueSaturation() {
        log.info(">>> [DEMO 1] MINH HỌA QUÁ TRÌNH TRÀN QUEUE & KÍCH HOẠT `CallerRunsPolicy` <<<");
        log.info("Cấu hình demo: corePoolSize=2 | maximumPoolSize=4 | queueCapacity=10 | keepAlive=3s");
        log.info("Gửi liên tục 30 tasks (mỗi task chạy ~60ms) vào ThreadPool...");

        BlockingQueue<Runnable> demoQueue = new ArrayBlockingQueue<>(10);
        RejectedExecutionHandler callerRunsHandler = new ThreadPoolExecutor.CallerRunsPolicy();

        ThreadPoolExecutor demoExecutor = new ThreadPoolExecutor(
                2,                   // corePoolSize
                4,                   // maximumPoolSize
                3, TimeUnit.SECONDS, // keepAliveTime
                demoQueue,
                callerRunsHandler
        );

        List<Future<?>> demoFutures = new ArrayList<>();

        for (int i = 1; i <= 30; i++) {
            final int taskId = i;
            log.info("[SUBMIT] Đang submit Task #{} | PoolSize={} (Max={}) | QueueSize={}/10",
                    String.format("%02d", taskId), demoExecutor.getPoolSize(),
                    demoExecutor.getMaximumPoolSize(), demoExecutor.getQueue().size());

            Future<?> f = demoExecutor.submit(() -> {
                String threadName = Thread.currentThread().getName();
                boolean isMainThread = threadName.equals("main");

                if (isMainThread) {
                    log.info("   [!] >>> CALLER_RUNS_POLICY KÍCH HOẠT <<< Task #{} đang được CHẠY TRỰC TIẾP bởi luồng nạp [{}]!",
                            String.format("%02d", taskId), threadName);
                } else {
                    log.info("   [-] Task #{} đang chạy trên worker thread [{}]",
                            String.format("%02d", taskId), threadName);
                }

                try {
                    Thread.sleep(60);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            demoFutures.add(f);

            try {
                Thread.sleep(5);
            } catch (InterruptedException ignored) {}
        }

        for (Future<?> f : demoFutures) {
            try {
                f.get();
            } catch (Exception ignored) {}
        }

        ExecutorUtils.shutdown(demoExecutor, "DemoExecutor");
        log.info(">>> [DEMO 1 HOÀN TẤT] Đã chứng minh trực quan CallerRunsPolicy chạy trên luồng main!");
    }

    /**
     * KỊCH BẢN CHÍNH: Xử lý Orders với cấu hình chuẩn của đề bài (10/20/1000/CallerRunsPolicy)
     * kết hợp Monitor Thread theo dõi kích thước Pool và Queue theo thời gian thực.
     */
    public static void runMainScenario(int totalOrders) {
        log.info("Đang sinh danh sách {} orders mẫu...", totalOrders);
        List<Order> orders = OrderGenerator.generate(totalOrders, 100, 200);

        BlockingQueue<Runnable> workQueue = new ArrayBlockingQueue<>(QUEUE_CAPACITY);
        RejectedExecutionHandler handler = new ThreadPoolExecutor.CallerRunsPolicy();

        ThreadPoolExecutor executor = new ThreadPoolExecutor(
                CORE_POOL_SIZE,
                MAXIMUM_POOL_SIZE,
                KEEP_ALIVE_TIME,
                TIME_UNIT,
                workQueue,
                handler
        );

        // Monitor Thread định kỳ mỗi 200ms in trạng thái nội bộ của ThreadPool
        // Dùng logger riêng với tên ngắn hơn để dễ phân biệt trong output
        Logger monitorLog = LoggerFactory.getLogger("Monitor");
        ScheduledExecutorService monitor = Executors.newSingleThreadScheduledExecutor();
        monitor.scheduleAtFixedRate(() ->
            monitorLog.info("PoolSize: {} (Core:{}, Max:{}) | Active: {} | Queue: {}/{} | Completed: {}",
                    executor.getPoolSize(), executor.getCorePoolSize(), executor.getMaximumPoolSize(),
                    executor.getActiveCount(), executor.getQueue().size(), QUEUE_CAPACITY,
                    executor.getCompletedTaskCount()),
            0, 200, TimeUnit.MILLISECONDS);

        long startTime = System.nanoTime();

        // Chia 100.000 orders thành 50 chunks (mỗi chunk 2.000 orders)
        int numChunks = 50;
        int chunkSize = (orders.size() + numChunks - 1) / numChunks;
        List<Callable<ChunkProcessor.ProcessResult>> tasks = new ArrayList<>(numChunks);

        for (int i = 0; i < orders.size(); i += chunkSize) {
            List<Order> subList = orders.subList(i, Math.min(i + chunkSize, orders.size()));
            tasks.add(() -> ChunkProcessor.processChunk(subList));
        }

        List<Future<ChunkProcessor.ProcessResult>> futures = new ArrayList<>(tasks.size());
        for (Callable<ChunkProcessor.ProcessResult> task : tasks) {
            futures.add(executor.submit(task));
        }

        // REDUCE: Thu thập kết quả tuần tự ở Main Thread
        int finalSuccess = 0;
        int finalFailed = 0;
        long finalTotalAmount = 0;
        int finalStockExported = 0;
        Map<Long, Long> finalUserMap = new HashMap<>();

        for (Future<ChunkProcessor.ProcessResult> f : futures) {
            try {
                ChunkProcessor.ProcessResult res = f.get();
                finalSuccess += res.successCount;
                finalFailed += res.failedCount;
                finalTotalAmount += res.totalAmount;
                finalStockExported += res.stockExportedInThisChunk;

                res.amountByUser.forEach((userId, amount) ->
                        finalUserMap.merge(userId, amount, Long::sum)
                );
            } catch (InterruptedException | ExecutionException e) {
                log.error("Lỗi khi nhận kết quả: {}", e.getMessage());
            }
        }

        long endTime = System.nanoTime();
        double elapsedMs = (endTime - startTime) / 1_000_000.0;

        monitor.shutdown();
        ExecutorUtils.shutdown(executor, "MainThreadPoolExecutor");

        long userMapTotal = finalUserMap.values().stream().mapToLong(Long::longValue).sum();
        boolean isCorrect = ((finalSuccess + finalFailed) == orders.size())
                && (userMapTotal == finalTotalAmount)
                && (finalStockExported <= INITIAL_STOCK);

        printReport(orders.size(), finalSuccess, finalFailed, finalTotalAmount,
                finalStockExported, INITIAL_STOCK - finalStockExported, finalUserMap,
                elapsedMs, isCorrect);
    }

    private static void printReport(int total, int success, int failed, long totalAmount,
                                     int stockExported, int stockRemaining,
                                     Map<Long, Long> amountByUser, double elapsedMs,
                                     boolean isCorrect) {
        log.info("");
        log.info("===== PHẦN 6 - KẾT QUẢ TỔNG HỢP (ThreadPoolExecutor 10/20/1000) =====");
        log.info("Tổng số order        : {}", total);
        log.info("Thành công            : {}", success);
        log.info("Thất bại               : {}", failed);
        log.info("Tổng (Thành công + Thất bại): {}", success + failed);
        log.info("Tổng tiền thành công   : {}", totalAmount);
        log.info("Xuất kho thành công    : {}", stockExported);
        log.info("Còn lại trong kho      : {}", stockRemaining);
        log.info("Thời gian xử lý (ms)   : {}", String.format("%.2f ms", elapsedMs));
        log.info("Trạng thái kiểm tra    : {}", isCorrect ? "OK - Kết quả chính xác 100%" : "LỖI - Sai lệch dữ liệu");
        log.info("Tổng tiền theo userId (top 5 hiển thị):");
        ReportPrinter.printAmountByUser(amountByUser);
    }
}
