package com.ruyuan.engine.pojo;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.ToString;

import java.util.List;

/**
 * 规则绑定定时器
 * */
@Data
@NoArgsConstructor
@AllArgsConstructor
@ToString
public class TriggerTimer {
    private long timeLimit;
    //需要关联组合规则,会把组合规则和顺序组合规则进行合并，通过正则表达式来进行处理
    private List<CombinationRuleParam> combinationRuleParams;

}
