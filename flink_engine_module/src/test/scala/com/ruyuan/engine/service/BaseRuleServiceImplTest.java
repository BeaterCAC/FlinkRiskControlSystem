package com.ruyuan.engine.service;

import com.ruyuan.engine.datagen.MockAppLogData;
import com.ruyuan.engine.datagen.RuleComplexParamDataGen;
import com.ruyuan.engine.pojo.ClientLog;
import com.ruyuan.engine.pojo.RuleComplexParam;
import org.junit.Test;

import static org.junit.Assert.*;

public class BaseRuleServiceImplTest {
    BaseRuleServiceImpl baseRuleService = new BaseRuleServiceImpl();
    ClientLog clientLog;
    RuleComplexParam ruleComplexParam;

    @Test
    public void mathRuleByCondition() {
        clientLog = MockAppLogData.getClientLogOneMessage();
        ruleComplexParam = RuleComplexParamDataGen.mockData();
        clientLog.setUserNo("gg2d6fC4");
        boolean condition = baseRuleService.mathRuleByCondition(clientLog, ruleComplexParam);
        System.out.println("是否匹配规则："+condition);
    }
}