package com.hmdp.service.impl;

import cn.hutool.core.bean.BeanUtil;
import cn.hutool.json.JSONUtil;
import com.hmdp.constant.RedisKeyManage;
import com.hmdp.delay.OrderCancelMessage;
import com.hmdp.dto.Result;

import com.hmdp.entity.VoucherOrder;
import com.hmdp.id.SnowflakeIdGenerator;
import com.hmdp.lock.DistributedLockConstants;
import com.hmdp.lock.ServiceLockTool;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.redis.RedisKeyBuild;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.IVoucherOrderService;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.utils.RedisIdWorker;

import com.hmdp.utils.UserHolder;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;

import org.redisson.api.RDelayedQueue;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ApplicationContext;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.connection.stream.*;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.Resource;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Duration;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;

/**
 * <p>
 *  服务实现类
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@Slf4j
@Service
public class VoucherOrderServiceImpl extends ServiceImpl<VoucherOrderMapper, VoucherOrder> implements IVoucherOrderService {

    //──────────────────────────────────────────────────────────────
    // 秒杀下单 —— Redis Stream 生产者/消费者消息队列逻辑
    //──────────────────────────────────────────────────────────────
    // 生产端（请求线程）seckillVoucher()：
    //   1. 执行 Lua 脚本 seckill.lua，在 Redis 内原子完成：
    //      - 查库存 get stockKey，不足返回 1；
    //      - 查重复下单 sismember orderKey userId，重复返回 2；
    //      - 扣库存 incrby stockKey -1；
    //      - 记录下单用户 sadd orderKey userId；
    //      - XADD stream.orders 入队（字段：userId / voucherId / id）。
    //   2. 全程不落库，直接返回 Result.ok() —— 秒杀接口只碰 Redis，扛高并发。
    //
    // 消费端（后台线程）@PostConstruct init() 启动的单线程 VoucherOrderHandler：
    //   1. XREADGROUP GROUP g1 c1 COUNT 1 BLOCK 2000 STREAMS stream.orders >
    //      阻塞读新消息（">" 表示只读未消费过的），没消息最多空转 2 秒；
    //   2. 解析成 VoucherOrder 后走 handleVoucherOrder()：
    //      - 先拿 Redisson 锁 lock:order:{userId}，同用户下单串行化；
    //      - 再走 proxy.createVoucherOrder()（@Transactional）：
    //          查重 -> UPDATE stock=stock-1 WHERE stock>0 -> INSERT 订单；
    //   3. XACK stream.orders g1 <id> 确认消息，把它从 PEL 移除；
    //   4. 主循环异常时进 handlerPendingList() 兜底：从 PEL 头部（偏移量 0）
    //      捞回未确认的孤儿消息重新下单（createVoucherOrder 幂等，不会重复建单）。
    //
    // 设计意图：把"校验+扣库存"（快，Redis）与"落库建单"（慢，MySQL）解耦，
    // 请求线程秒回、DB 压力由异步消费者摊平，兼顾性能和不丢单。
    //
    // 已知小坑：
    //   1. handlerPendingList() 的 XACK 流名已统一为 SECKILL_STREAM；
    //   2. handlerPendingList() 直接调 createVoucherOrder，没走 Redisson 锁，
    //      高并发极端情况下存在重复建单的窗口（靠 DB 查重兜底）。
    //──────────────────────────────────────────────────────────────

    @Resource
    private ISeckillVoucherService seckillVoucherService;
    @Resource
    private RedisIdWorker redisIdWorker;
    @Autowired
    private StringRedisTemplate redis;
    @Resource
    private SnowflakeIdGenerator snowflakeIdGenerator;
    @Resource(name = "orderCancelDelayedQueue")
    private RDelayedQueue<String> orderCancelDelayedQueue;

    @Value("${hmdp.order.cancel-delay-seconds:900}")
    private long cancelDelaySeconds;

    private volatile boolean running = true;



    private static final DefaultRedisScript<Long> SECKILL_SCRIP;
    static {
        SECKILL_SCRIP = new DefaultRedisScript<>();
        SECKILL_SCRIP.setLocation(new ClassPathResource("seckill.lua"));
        SECKILL_SCRIP.setResultType(Long.class);
    }

    //创建阻塞队列
//    private BlockingQueue<VoucherOrder> orderTasks = new ArrayBlockingQueue<>(1024 * 1024);

    private final ExecutorService seckill_order_executorservice =
            Executors.newSingleThreadExecutor();


    /*
    @PostConstruct
    private void init(){
        seckill_order_executorservice.submit(new VoucherOrderHandler());
    }

    private IVoucherOrderService proxy;

    private class VoucherOrderHandler implements Runnable{

        @Override
        public void run() {
            while (true){
                //获取队列中的订单信息
                try {
                    VoucherOrder voucherOrder = orderTasks.take();

                    handleVoucherOrder(voucherOrder);
                } catch (Exception e) {
                    log.error("处理订单异常",e);
                }

            }
        }
    }
*/

    @PostConstruct
    private void init(){
        seckill_order_executorservice.submit(new VoucherOrderHandler());
    }

    @Resource
    private ServiceLockTool serviceLockTool;

    @Resource
    private ApplicationContext applicationContext;

    /**
     * 拿自身代理，保证 createVoucherOrder 的 @Transactional 生效。
     * 不能缓存到实例字段：应用重启后消费者处理 pending 消息时字段可能为 null。
     */
    private IVoucherOrderService selfProxy() {
        return applicationContext.getBean(IVoucherOrderService.class);
    }

    private class VoucherOrderHandler implements Runnable{

        @Override
        public void run() {
            String queueName = RedisKeyManage.SECKILL_STREAM.getKey();
            while (running){
                //获取消息队列中的订单信息
                try {
                    //判断获取消息是否成功-xread gruop g1 c1(消费者) count 1 block 2000 streams.orders >
                    List<MapRecord<String, Object, Object>> list = redis.opsForStream().read(
                            Consumer.from("g1", "c1"),
                            StreamReadOptions.empty().count(1).block(Duration.ofSeconds(2)),
                            StreamOffset.create(queueName, ReadOffset.lastConsumed())
                    );

                    //没有消息，继续循环
                    if( list==null || list.isEmpty()){
                        continue;
                    }
                    //有消息-下单
                    //解析list中的消息
                    MapRecord<String, Object, Object> record = list.get(0);
                    Map<Object, Object> values = record.getValue();
                    VoucherOrder voucherOrder = BeanUtil.fillBeanWithMap(values, new VoucherOrder(), true);
                    handleVoucherOrder(voucherOrder);

                    //ACK确认 stream.orders g1 id
                    redis.opsForStream().acknowledge(queueName,"g1",record.getId());


                    
                } catch (Exception e) {
                    if(!running){
                        break;
                    }
                    log.error("处理订单异常",e);
                    handlerPendingList();
                }

            }
        }

        private void handlerPendingList() {
            while (running) {
                try {
                    // 1.获取pending-list中的订单信息 XREADGROUP GROUP g1 c1 COUNT 1 BLOCK 2000 STREAMS s1 0
                    List<MapRecord<String, Object, Object>> list = redis.opsForStream().read(
                            Consumer.from("g1", "c1"),
                            StreamReadOptions.empty().count(1),
                            StreamOffset.create(RedisKeyManage.SECKILL_STREAM.getKey(), ReadOffset.from("0"))
                    );
                    // 2.判断订单信息是否为空
                    if (list == null || list.isEmpty()) {
                        // 如果为null，说明没有异常消息，结束循环
                        break;
                    }
                    // 解析数据
                    MapRecord<String, Object, Object> record = list.get(0);
                    Map<Object, Object> value = record.getValue();
                    VoucherOrder voucherOrder = BeanUtil.fillBeanWithMap(value, new VoucherOrder(), true);

                    // 3.创建订单：必须走代理，@Transactional 才生效；同时加锁
                    Long userId = voucherOrder.getUserId();
                    serviceLockTool.execute(
                            () -> selfProxy().createVoucherOrder(voucherOrder),
                            DistributedLockConstants.CREATE_VOUCHER_ORDER,
                            new String[]{String.valueOf(userId)},
                            1
                    );

                    // 4.确认消息 XACK
                    redis.opsForStream().acknowledge(RedisKeyManage.SECKILL_STREAM.getKey(), "g1", record.getId());
                } catch (Exception e) {
                    if (!running) {
                        break;
                    }
                    log.error("处理pending-list订单异常", e);
                    try {
                        Thread.sleep(20);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
            }
        }
    }



    public void handleVoucherOrder(VoucherOrder voucherOrder) {
        // 同一用户下单串行化
        Long userId = voucherOrder.getUserId();

        serviceLockTool.execute(
                () -> selfProxy().createVoucherOrder(voucherOrder),
                DistributedLockConstants.CREATE_VOUCHER_ORDER,
                new String[]{String.valueOf(userId)},
                1
        );
    }



    @PreDestroy
    public void destroy() {
        running = false;
        seckill_order_executorservice.shutdownNow();
    }

    @Override
    public Result seckillVoucher(Long voucherId) throws InterruptedException {
        //获取用户
        Long userId = UserHolder.getUser().getId();
        //获取订单id
        long orderId = snowflakeIdGenerator.nextId();
        //1.lua脚本改造：完整 key 由 Java 传入，Lua 只消费 KEYS
        String stockKey = RedisKeyBuild.rawKey(RedisKeyManage.SECKILL_STOCK, voucherId);
        String orderKey = RedisKeyBuild.rawKey(RedisKeyManage.SECKILL_ORDER, voucherId);
        // Stream key 暂时保持裸名，避免迁移已有消息和 consumer group
        String streamKey = RedisKeyManage.SECKILL_STREAM.getKey();
        Long result = redis.execute(
                SECKILL_SCRIP, List.of(stockKey, orderKey, streamKey),
                voucherId.toString(),
                userId.toString(),
                String.valueOf(orderId)
        );
        //2判断是否为0
        int value = result.intValue();
        if(value != 0){
            return Result.fail(value==1?"库存不足":"不能重复下单");
        }
        //2.1不为0


        //2.2为0，有购买资格，消息队列中去
        log.info("订单id:"+orderId);



        return Result.ok();
        /*
        Long userId = UserHolder.getUser().getId();
        //1.lua脚本改造
        Long result = redis.execute(
                SECKILL_SCRIP, Collections.emptyList(),
                voucherId.toString(), userId.toString()
        );
        //2判断是否为0
        int value = result.intValue();
        if(value != 0){
            return Result.fail(value==1?"库存不足":"不能重复下单");
        }
        //2.1不为0
        long orderId = redisIdWorker.nextId("order");
        //TODO 保存阻塞队列
        //2.2为0，有购买资格，放到阻塞队列中去
        log.info("订单id:"+orderId);

        VoucherOrder voucherOrder = new VoucherOrder();
        voucherOrder.setVoucherId(voucherId);
        voucherOrder.setUserId(userId);
        voucherOrder.setId(orderId);

        //2.4创建阻塞队列

        orderTasks.add(voucherOrder);//加入阻塞队列

        //获取代理对象，触发事务
        proxy = (IVoucherOrderService)AopContext.currentProxy();

        return Result.ok(orderId);
        */

    }


    @Transactional
    public  void createVoucherOrder(VoucherOrder voucherOrder) {
        //判断是否重复抢购
        //查询订单，判断是否存在
        Long userId = voucherOrder.getUserId();
        log.info("用户id:",userId);


        long count = query().eq("user_id", userId).eq("voucher_id", voucherOrder.getVoucherId()).count();
        if(count>0){
            log.error("不允许重复下单");
            return;
        }
        //---创建订单
        //5.扣减库存
        boolean success = seckillVoucherService.update()
                .setSql("stock = stock -1")
                .eq("voucher_id", voucherOrder.getVoucherId()).gt("stock", 0)//相当于where id =? and stock = ?
                .update();
        if (!success) {
            //扣减失败
            log.error("库存不足");
            return;
        }


        if(!save(voucherOrder)){
            log.error("保存订单失败,userId = {}，voucherId = {}",
                    voucherOrder.getUserId(),voucherOrder.getVoucherId());
            return;
        }
        scheduleCancel(voucherOrder);
    }

    private void scheduleCancel(VoucherOrder order) {
        Runnable send = () -> {
            OrderCancelMessage message = new OrderCancelMessage(
                    order.getId(), order.getUserId(), order.getVoucherId());
            try {
                orderCancelDelayedQueue.offer(
                        JSONUtil.toJsonStr(message),
                        cancelDelaySeconds,
                        TimeUnit.SECONDS);
                log.info("投递延迟取消消息 orderId={}, delay={}s",
                        order.getId(), cancelDelaySeconds);
            } catch (Exception e) {
                log.error("投递延迟取消消息失败 orderId={}", order.getId(), e);
            }
        };

        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(
                    new TransactionSynchronization() {
                        @Override
                        public void afterCommit() {
                            send.run();
                        }
                    });
        } else {
            send.run();
        }
    }

    @Override
    @Transactional
    public void cancelIfUnpaid(Long orderId) {
        VoucherOrder order = getById(orderId);
        if (order == null || !Integer.valueOf(1).equals(order.getStatus())) {
            log.info("订单无需取消 orderId={}, status={}",
                    orderId, order == null ? "not found" : order.getStatus());
            return;
        }

        boolean updated = update()
                .eq("id", orderId)
                .eq("status", 1)
                .set("status", 4)
                .set("update_time", LocalDateTime.now())
                .update();
        if (!updated) {
            log.info("订单状态已被其他线程修改，跳过 orderId={}", orderId);
            return;
        }

        seckillVoucherService.update()
                .setSql("stock = stock + 1")
                .eq("voucher_id", order.getVoucherId())
                .update();

        String stockKey = RedisKeyBuild.rawKey(
                RedisKeyManage.SECKILL_STOCK, order.getVoucherId());
        String orderKey = RedisKeyBuild.rawKey(
                RedisKeyManage.SECKILL_ORDER, order.getVoucherId());

        if (Boolean.TRUE.equals(redis.hasKey(stockKey))) {
            redis.opsForValue().increment(stockKey);
        } else {
            log.warn("Redis 库存 key 不存在，跳过回补: {}", stockKey);
        }
        redis.opsForSet().remove(orderKey, String.valueOf(order.getUserId()));

        log.info("订单取消成功 orderId={}, userId={}, voucherId={}",
                orderId, order.getUserId(), order.getVoucherId());
    }



    /*
    @Override
    public Result seckillVoucher(Long voucherId) throws InterruptedException {
        //1.查询优惠卷
        SeckillVoucher voucher = seckillVoucherService.getById(voucherId);
        log.info("当前优惠卷数量:"+voucher.getStock());
        //2.判断是否秒杀券
        LocalDateTime beginTime = voucher.getBeginTime();
        if(beginTime.isAfter(LocalDateTime.now())){
            //还没开始
            return Result.fail("秒杀尚未开始");
        }

        //3.判断是否结束
        LocalDateTime endTime = voucher.getEndTime();
        if(endTime.isBefore(LocalDateTime.now())){
            //已经结束！
            return Result.fail("秒杀已结束");
        }

        //4.判断库存是否充足
        Integer stock = voucher.getStock();
        if(stock<1){
            return Result.fail("库存不足");
        }


        Long userId = UserHolder.getUser().getId();
//        synchronized (userId.toString().intern()){//intern()解决字符串常量池中字符串相同，对象不同
//
//            //获取代理对象，跟事务有关的对象
//            IVoucherOrderService proxy = (IVoucherOrderService)AopContext.currentProxy();
//
//            return proxy.createVoucherOrder(voucherId);
//        }

//        获取代理对象，跟事务有关的对象

        //

//        SimpleRedisLock lock = new SimpleRedisLock("lock" + userId,redis);


        //使用Redisson的锁

        RLock lock = redissonClient.getLock("lock:order:" + userId);//指定锁名称

        boolean isLock = lock.tryLock();//无参，失败不等待
        if(!isLock){
            //获取锁失败
            return Result.fail("请勿重复下单");
        }
        try {
            IVoucherOrderService proxy = (IVoucherOrderService)AopContext.currentProxy();
            return proxy.createVoucherOrder(voucherId);
        }finally {
            //释放锁
            lock.unlock();

        }

    }
    */


    /*
    @Transactional
    public  Result createVoucherOrder(Long voucherId) {
        //判断是否重复抢购
        //查询订单，判断是否存在
        Long userId = UserHolder.getUser().getId();


        long count = query().eq("user_id", userId).eq("voucher_id", voucherId).count();
        if(count>0){
            return Result.fail("不能重复下单");
        }
        //---创建订单
        //5.扣减库存
        boolean success = seckillVoucherService.update()
                .setSql("stock = stock -1")
                .eq("voucher_id", voucherId).gt("stock", 0)//相当于where id =? and stock = ?
                .update();
        if (!success) {
            //扣减失败
            return Result.fail("库存不足！");
        }
        //6.创建订单
        long orderId = redisIdWorker.nextId("order");
        VoucherOrder voucherOrder = new VoucherOrder();
        voucherOrder.setId(orderId);
        voucherOrder.setUserId(userId);
        voucherOrder.setVoucherId(voucherId);
        voucherOrder.setCreateTime(LocalDateTime.now());
        voucherOrder.setCreateTime(LocalDateTime.now());

        save(voucherOrder);
        //7.返回订单id

        return Result.ok(orderId);

    }


     */




}
