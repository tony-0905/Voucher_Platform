package com.hmdp.dto;

import lombok.Data;

import java.util.List;

@Data
public class VoucherSubscribeBatchDto {
    private List<Long> voucherIdList;
}