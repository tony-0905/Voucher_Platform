package com.hmdp.id;

public class SnowflakeIdGenerator {
    private static final long EPOCH = 1288834974657L;   // 2010-11-04

    private static final long WORKER_BITS = 5L;
    private static final long DC_BITS = 5L;
    private static final long SEQ_BITS = 12L;

    private static final long MAX_WORKER = ~(-1L << WORKER_BITS);   // 31
    private static final long MAX_DC = ~(-1L << DC_BITS);           // 31
    private static final long MAX_SEQ = ~(-1L << SEQ_BITS);         // 4095

    private static final long WORKER_SHIFT = SEQ_BITS;              // 12
    private static final long DC_SHIFT = SEQ_BITS + WORKER_BITS;    // 17
    private static final long TS_SHIFT = SEQ_BITS + WORKER_BITS + DC_BITS; // 22

    private final long workerId;
    private final long dataCenterId;

    private long sequence = 0L;
    private long lastTimestamp = -1L;

    public SnowflakeIdGenerator(long workerId,long dataCenterId){
        if(workerId < 0 || workerId > MAX_WORKER){
            throw new IllegalArgumentException("workerId 必须在0~31");
        }
        if(dataCenterId < 0  || dataCenterId > MAX_DC ){
            throw new IllegalArgumentException("dataCenterId 必须在0~31");
        }
        this.dataCenterId=dataCenterId;
        this.workerId = workerId;
    }

    // 获取下一个id
    public synchronized long nextId(){
        long timestamp = System.currentTimeMillis();

        if(timestamp < lastTimestamp){
            long offset = lastTimestamp  - timestamp;
            if(offset <= 5){
                timestamp = waitUntil(lastTimestamp);
            }else {
                throw new IllegalStateException("时间回拨，无法生成ID");
            }
        }

        if(timestamp == lastTimestamp){
            sequence = (sequence + 1) & MAX_SEQ;
            if(sequence  == 0){
                timestamp = waitNextMillis(lastTimestamp);
            }
        }else {
            sequence = 0;
        }

        lastTimestamp = timestamp;

        //组装返回
        return ((timestamp - EPOCH) << TS_SHIFT) |
                (dataCenterId << DC_SHIFT) |
                (workerId << WORKER_SHIFT) |
                sequence;

    }


    private long waitUntil(long target){
        long timestamp = System.currentTimeMillis();
        while(timestamp < target){
            timestamp = System.currentTimeMillis();
        }
        return timestamp;
    }

    private long waitNextMillis(long last){
        long timestamp = System.currentTimeMillis();
        while (timestamp <= last){
            timestamp = System.currentTimeMillis();
        }
        return timestamp;
    }


}

