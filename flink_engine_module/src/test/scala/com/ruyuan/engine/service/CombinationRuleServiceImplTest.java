package com.ruyuan.engine.service;

import com.ruyuan.engine.datagen.MockAppLogData;
import com.ruyuan.engine.datagen.RuleComplexParamDataGen;
import com.ruyuan.engine.pojo.ClientLog;
import com.ruyuan.engine.pojo.RuleComplexParam;
import com.ruyuan.engine.pojo.RuleEventExecuteParam;
import org.junit.Test;

import java.util.List;

import static org.junit.Assert.*;

public class CombinationRuleServiceImplTest {
    RuleComplexParam ruleComplexParam;
    Iterable<ClientLog> clientLogs;

    CombinationRuleServiceImpl combinationRuleServiceImpl = new CombinationRuleServiceImpl(null);
    /**
     * 测试组合规则
     * */
    @Test
    public void matchClientLogAndCombinationRuleParams() {
        ruleComplexParam = RuleComplexParamDataGen.mockData();
        clientLogs = MockAppLogData.DataGenClientLogIterator();
        List<RuleEventExecuteParam> combinationRuleParams = ruleComplexParam.getCombinationRuleParams();
        combinationRuleServiceImpl.matchClientLogAndCombinationRuleParams(clientLogs,combinationRuleParams);
        System.out.println(clientLogs);
        System.out.println(combinationRuleParams);
        for (RuleEventExecuteParam ruleEventExecuteParam:combinationRuleParams) {
            System.out.println("实际匹配次数："+ruleEventExecuteParam.getCombinationMatchCount()+"  要求匹配的次数："+ruleEventExecuteParam.getThreshold());
        }

    }
}