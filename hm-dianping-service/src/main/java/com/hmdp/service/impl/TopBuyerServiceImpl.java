package com.hmdp.service.impl;

import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import com.hmdp.constant.RedisKeyManage;
import com.hmdp.entity.Voucher;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.entity.VoucherOrderRouter;
import com.hmdp.enums.OrderStatus;
import com.hmdp.mapper.VoucherMapper;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.model.SeckillVoucherFullModel;
import com.hmdp.redis.RedisCache;
import com.hmdp.redis.RedisKeyBuild;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.ITopBuyerService;
import com.hmdp.service.IVoucherOrderRouterService;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 店铺 Top 买家日榜：Redis ZSET 累计，Redis 为空时回退 DB 统计
 *
 * @author 阿龙
 * @since 2026-12-19
 */
@Slf4j
@Service
public class TopBuyerServiceImpl implements ITopBuyerService {

    private static final DateTimeFormatter DAY_FORMATTER = DateTimeFormatter.ofPattern("yyyyMMdd");

    @Resource
    private RedisCache redisCache;

    @Resource
    private ISeckillVoucherService seckillVoucherService;

    @Resource
    private VoucherMapper voucherMapper;

    @Resource
    private IVoucherOrderRouterService routerService;

    @Resource
    private VoucherOrderMapper voucherOrderMapper;

    @Value("${seckill.top-buyers.ttl-days:90}")
    private long ttlDays;

    @Override
    public void recordPurchase(Long voucherId, Long userId) {
        if (voucherId == null || userId == null) {
            return;
        }
        try {
            Long shopId = resolveShopId(voucherId);
            if (shopId == null) {
                return;
            }
            String key = dailyKey(shopId, LocalDate.now());
            StringRedisTemplate raw = redisCache.raw();
            raw.opsForZSet().incrementScore(key, String.valueOf(userId), 1D);
            Long expire = raw.getExpire(key);
            if (expire == null || expire < 0) {
                raw.expire(key, Duration.ofDays(Math.max(1L, ttlDays)));
            }
        } catch (Exception e) {
            log.error("记录 Top 买家失败 voucherId={} userId={}", voucherId, userId, e);
        }
    }

    @Override
    public void recordCancel(Long voucherId, Long userId, LocalDateTime orderCreateTime) {
        if (voucherId == null || userId == null) {
            return;
        }
        try {
            Long shopId = resolveShopId(voucherId);
            if (shopId == null) {
                return;
            }
            LocalDate orderDate = orderCreateTime == null ? LocalDate.now() : orderCreateTime.toLocalDate();
            String key = dailyKey(shopId, orderDate);
            StringRedisTemplate raw = redisCache.raw();
            Double score = raw.opsForZSet().incrementScore(key, String.valueOf(userId), -1D);
            if (score == null || score <= 0) {
                raw.opsForZSet().remove(key, String.valueOf(userId));
            }
        } catch (Exception e) {
            log.error("取消订单扣减 Top 买家失败 voucherId={} userId={}", voucherId, userId, e);
        }
    }

    @Override
    public List<Long> getTopBuyerUserIds(Long shopId, int days, int count) {
        List<Long> result = new ArrayList<>();
        if (shopId == null || days <= 0 || count <= 0) {
            return result;
        }
        try {
            result = readTopBuyersFromRedis(shopId, days, count);
        } catch (Exception e) {
            log.error("读取 Redis Top 买家失败 shopId={}，回退 DB", shopId, e);
        }
        if (result.isEmpty()) {
            result = queryTopBuyersFromDb(shopId, days, count);
        }
        return result;
    }

    private String dailyKey(Long shopId, LocalDate date) {
        return RedisKeyBuild.rawKey(RedisKeyManage.SECKILL_SHOP_TOP_BUYERS_DAILY,
                shopId, date.format(DAY_FORMATTER));
    }

    private Long resolveShopId(Long voucherId) {
        SeckillVoucherFullModel voucher = seckillVoucherService.queryByVoucherId(voucherId);
        if (voucher != null && voucher.getShopId() != null) {
            return voucher.getShopId();
        }
        Voucher dbVoucher = voucherMapper.selectById(voucherId);
        if (dbVoucher == null) {
            return null;
        }
        return dbVoucher.getShopId();
    }

    private List<Long> readTopBuyersFromRedis(Long shopId, int days, int count) {
        StringRedisTemplate raw = redisCache.raw();
        LocalDate today = LocalDate.now();
        List<String> dailyKeys = new ArrayList<>();
        for (int i = 0; i < days; i++) {
            dailyKeys.add(dailyKey(shopId, today.minusDays(i)));
        }
        String queryKey = dailyKeys.get(0);
        if (dailyKeys.size() > 1) {
            String unionKey = RedisKeyBuild.rawKey(RedisKeyManage.SECKILL_SHOP_TOP_BUYERS_UNION,
                    shopId, String.valueOf(System.currentTimeMillis()));
            List<String> otherKeys = new ArrayList<>(dailyKeys.subList(1, dailyKeys.size()));
            raw.opsForZSet().unionAndStore(dailyKeys.get(0), otherKeys, unionKey);
            raw.expire(unionKey, Duration.ofSeconds(60));
            queryKey = unionKey;
        }
        Set<String> members = raw.opsForZSet().reverseRange(queryKey, 0, count - 1L);
        List<Long> userIds = new ArrayList<>();
        if (members == null) {
            return userIds;
        }
        for (String member : members) {
            try {
                userIds.add(Long.valueOf(member));
            } catch (NumberFormatException e) {
                log.warn("Top 买家集合存在非法 userId={}", member);
            }
        }
        return userIds;
    }

    private List<Long> queryTopBuyersFromDb(Long shopId, int days, int count) {
        List<Long> userIds = new ArrayList<>();
        try {
            QueryWrapper<Voucher> voucherQuery = new QueryWrapper<>();
            voucherQuery.eq("shop_id", shopId);
            List<Voucher> vouchers = voucherMapper.selectList(voucherQuery);
            if (vouchers == null || vouchers.isEmpty()) {
                return userIds;
            }
            List<Long> voucherIds = new ArrayList<>();
            for (Voucher voucher : vouchers) {
                voucherIds.add(voucher.getId());
            }
            LocalDateTime since = LocalDateTime.now().minusDays(days);
            List<VoucherOrderRouter> routers = routerService.lambdaQuery()
                    .in(VoucherOrderRouter::getVoucherId, voucherIds)
                    .ge(VoucherOrderRouter::getCreateTime, since)
                    .list();
            if (routers == null || routers.isEmpty()) {
                return userIds;
            }
            Map<Long, Integer> countMap = new HashMap<>();
            for (VoucherOrderRouter router : routers) {
                QueryWrapper<VoucherOrder> orderQuery = new QueryWrapper<>();
                orderQuery.eq("id", router.getOrderId())
                        .eq("user_id", router.getUserId())
                        .eq("voucher_id", router.getVoucherId())
                        .eq("status", OrderStatus.NORMAL.getCode());
                Long normalCount = voucherOrderMapper.selectCount(orderQuery);
                if (normalCount == null || normalCount <= 0) {
                    continue;
                }
                Integer old = countMap.get(router.getUserId());
                countMap.put(router.getUserId(), old == null ? 1 : old + 1);
            }
            List<Map.Entry<Long, Integer>> entries = new ArrayList<>(countMap.entrySet());
            Collections.sort(entries, new Comparator<Map.Entry<Long, Integer>>() {
                @Override
                public int compare(Map.Entry<Long, Integer> a, Map.Entry<Long, Integer> b) {
                    int compare = Integer.compare(b.getValue(), a.getValue());
                    if (compare != 0) {
                        return compare;
                    }
                    return Long.compare(a.getKey(), b.getKey());
                }
            });
            int limit = Math.min(count, entries.size());
            for (int i = 0; i < limit; i++) {
                userIds.add(entries.get(i).getKey());
            }
        } catch (Exception e) {
            log.error("DB 统计 Top 买家失败 shopId={}", shopId, e);
        }
        return userIds;
    }
}
