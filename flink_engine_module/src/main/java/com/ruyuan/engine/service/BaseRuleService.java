package com.ruyuan.engine.service;

import akka.stream.Client;
import com.ruyuan.engine.pojo.ClientLog;
import com.ruyuan.engine.pojo.RuleComplexParam;

/**
 * 原子规则条件匹配接口
 * */
public interface BaseRuleService {
    public boolean mathRuleByCondition(ClientLog log, RuleComplexParam ruleComplexParam);
}
