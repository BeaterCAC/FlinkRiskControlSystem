package com.ruyuan.engine.service;
import com.ruyuan.engine.pojo.RuleComplexParam;
import com.ruyuan.engine.pojo.RuleEventExecuteParam;

public interface CombinationRuleService {
    public boolean mathRuleConditionCount(String userID, RuleComplexParam ruleComplexParam);
    public boolean mathRuleConditionCount(RuleComplexParam ruleComplexParam);
    public boolean mathRuleConditionCount(String userID, RuleEventExecuteParam ruleEventExecuteParam);
    public boolean mathRuleConditionCount(RuleEventExecuteParam ruleEventExecuteParam);

}
