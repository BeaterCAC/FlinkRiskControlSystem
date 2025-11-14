package com.ruyuan.engine.service;

import com.ruyuan.engine.datagen.MockAppLogData;
import com.ruyuan.engine.datagen.RuleComplexParamDataGen;
import com.ruyuan.engine.pojo.ClientLog;
import com.ruyuan.engine.pojo.RuleComplexParam;
import com.ruyuan.engine.pojo.RuleEventExecuteParam;

import java.util.List;

import static org.junit.Assert.*;

public class SequenceRuleServiceImplTest {
    static SequenceRuleServiceImpl sequenceRuleServiceImpl = new SequenceRuleServiceImpl(null);
    static RuleComplexParam ruleComplexParam;

    public static void main(String[] args) {
        ruleComplexParam = RuleComplexParamDataGen.mockData();
        List<RuleEventExecuteParam> sequenceRuleParams = ruleComplexParam.getSequenceRuleParams();
        Iterable<ClientLog> clientLogs = MockAppLogData.DataGenClientLogIterator();
        System.out.println(clientLogs);
        System.out.println(sequenceRuleParams);
        //匹配的步骤
        int lastStep = sequenceRuleServiceImpl.matchRuleComplexMaxStep(clientLogs, sequenceRuleParams);
        boolean b = lastStep == sequenceRuleParams.size();
        System.out.println("匹配的步骤为："+lastStep+" 匹配结果为："+b);
    }

}