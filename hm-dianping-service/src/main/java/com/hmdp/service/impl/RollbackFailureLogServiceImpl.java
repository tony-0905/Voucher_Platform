package com.hmdp.service.impl;

import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.entity.RollbackFailureLog;
import com.hmdp.mapper.RollbackFailureLogMapper;
import com.hmdp.service.IRollbackFailureLogService;
import org.springframework.stereotype.Service;

@Service
public class RollbackFailureLogServiceImpl
        extends ServiceImpl<RollbackFailureLogMapper, RollbackFailureLog>
        implements IRollbackFailureLogService {
}
