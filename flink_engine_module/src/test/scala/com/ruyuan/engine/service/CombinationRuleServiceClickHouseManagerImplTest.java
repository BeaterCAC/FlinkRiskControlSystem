package com.ruyuan.engine.service;

import com.ruyuan.engine.pojo.RuleComplexParam;
import com.ruyuan.engine.pojo.RuleEventExecuteParam;
import org.junit.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;

import static org.junit.Assert.*;

public class CombinationRuleServiceClickHouseManagerImplTest {

    CombinationRuleServiceClickHouseManagerImpl combinationRuleServiceClickHouseManager = new CombinationRuleServiceClickHouseManagerImpl();
    @Test
    public void mathRuleConditionCount() {
        //2. 组合规则
        ArrayList<RuleEventExecuteParam> combinationRuleParams = new ArrayList<RuleEventExecuteParam>();

        //组合规则1
        RuleEventExecuteParam ruleEventExecuteParam1 = new RuleEventExecuteParam();
        ruleEventExecuteParam1.setEventId("M");
        HashMap<String,String> ruleEventCombination1 = new HashMap<>();
        ruleEventCombination1.put("tagCondition1","tagValue1");
        ruleEventCombination1.put("tagCondition2","tagValue2");
        ruleEventExecuteParam1.setProperties(ruleEventCombination1);
        //该规则需要满足的次数
        ruleEventExecuteParam1.setThreshold(2);

        //组合规则2
        RuleEventExecuteParam ruleEventExecuteParam2 = new RuleEventExecuteParam();
        ruleEventExecuteParam2.setEventId("S");
        HashMap<String,String> ruleEventCombination2 = new HashMap<>();
        ruleEventCombination2.put("tagCondition1","tagValue1");
        ruleEventCombination2.put("tagCondition2","tagValue2");
        ruleEventExecuteParam2.setProperties(ruleEventCombination2);
        ruleEventExecuteParam2.setThreshold(2);

        combinationRuleParams.add(ruleEventExecuteParam1);
        combinationRuleParams.add(ruleEventExecuteParam2);
        RuleComplexParam ruleComplexParam = new RuleComplexParam();
        ruleComplexParam.setCombinationRuleParams(combinationRuleParams);
        boolean result = combinationRuleServiceClickHouseManager.mathRuleConditionCount("2A7eGfG1", ruleComplexParam);
        System.out.println(result);
        List<RuleEventExecuteParam> combinationRuleParams1 = ruleComplexParam.getCombinationRuleParams();
        for(RuleEventExecuteParam ruleEventExecuteParam:combinationRuleParams1) {
            System.out.println("满足次数："+ruleEventExecuteParam.getCombinationMatchCount()+" 要求次数："+ruleEventExecuteParam.getThreshold());
        }

    }
}