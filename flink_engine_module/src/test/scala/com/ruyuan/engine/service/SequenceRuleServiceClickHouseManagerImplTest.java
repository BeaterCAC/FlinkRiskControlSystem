package com.ruyuan.engine.service;

import com.ruyuan.engine.pojo.ClientLog;
import com.ruyuan.engine.pojo.RuleComplexParam;
import com.ruyuan.engine.pojo.RuleEventExecuteParam;
import org.junit.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;

import static org.junit.Assert.*;

public class SequenceRuleServiceClickHouseManagerImplTest {
    SequenceRuleServiceClickHouseManagerImpl sequenceRuleServiceClickHouseManager = new SequenceRuleServiceClickHouseManagerImpl();

    @Test
    public void mathRuleSequenceCount() {
        //定义sql
        String sql = "SELECT\n" +
                "  userNo,\n" +
                "  sequenceMatch('.*(?1).*(?2).*(?3)')(\n" +
                "    toDateTime(`detailTime`),\n" +
                "    eventId = 'M' and properties['tagCondition1']='tagValue1',\n" +
                "    eventId = 'A' and properties['tagCondition5']='tagValue5',\n" +
                "    eventId = 'C' and properties['tagCondition1']='tagValue1'\n" +
                "  ) as match3,\n" +
                "  \n" +
                "  sequenceMatch('.*(?1).*(?2).*')(\n" +
                "    toDateTime(`detailTime`),\n" +
                "    eventId = 'M' and properties['tagCondition1']='tagValue1',\n" +
                "    eventId = 'A' and properties['tagCondition1']='tagValue1',\n" +
                "    eventId = 'C' and properties['tagCondition1']='tagValue1'\n" +
                "  ) as match2,\n" +
                "  \n" +
                "  sequenceMatch('.*(?1).*')(\n" +
                "    toDateTime(`detailTime`),\n" +
                "    eventId = 'M' and properties['tagCondition1']='tagValue1',\n" +
                "    eventId = 'A' and properties['tagCondition1']='tagValue1',\n" +
                "    eventId = 'C' and properties['tagCondition1']='tagValue1'\n" +
                "  ) as match1\n" +
                "\n" +
                "from clientLogDetail\n" +
                "where  \n" +
                "  userNo = '2A7eGfG1' \n" +
                "    and \n" +
                "  detailTime >= 0\n" +
                "    and \n" +
                "  detailTime <= 1642610273\n" +
                "    and \n" +
                "  (\n" +
                "        (eventId='M' and properties['tagCondition1']='tagValue1')\n" +
                "     or (eventId = 'A' and properties['tagCondition1']='tagValue1')\n" +
                "     or (eventId = 'C' and properties['tagCondition1']='tagValue1')\n" +
                "  )\n" +
                "group by userNo;";

        RuleComplexParam ruleComplexParam = new RuleComplexParam();
        ruleComplexParam.setSequenceRuleDynamicSql(sql);
        //3. 顺序组合规则
        List<RuleEventExecuteParam> sequenceRuleParams = new ArrayList<RuleEventExecuteParam>();
        //顺序规则1
        RuleEventExecuteParam sequenceRuleParams1 = new RuleEventExecuteParam();
        sequenceRuleParams1.setEventId("A");
        HashMap<String,String> sequenceRuleParamsMap1 = new HashMap<>();
        sequenceRuleParamsMap1.put("tagCondition1","tagValue1");
        sequenceRuleParamsMap1.put("tagCondition2","tagValue2");
        sequenceRuleParams1.setProperties(sequenceRuleParamsMap1);

        //顺序规则2
        RuleEventExecuteParam sequenceRuleParams2 = new RuleEventExecuteParam();
        sequenceRuleParams2.setEventId("C");
        HashMap<String,String> sequenceRuleParamsMap2 = new HashMap<>();
        sequenceRuleParamsMap2.put("tagCondition1","tagValue1");
        sequenceRuleParamsMap2.put("tagCondition2","tagValue2");
        sequenceRuleParams2.setProperties(sequenceRuleParamsMap2);

        //顺序规则3
        RuleEventExecuteParam sequenceRuleParams3 = new RuleEventExecuteParam();
        sequenceRuleParams3.setEventId("S");
        HashMap<String,String> sequenceRuleParamsMap3 = new HashMap<>();
        sequenceRuleParamsMap3.put("tagCondition1","tagValue1");
        sequenceRuleParamsMap3.put("tagCondition2","tagValue2");
        sequenceRuleParams3.setProperties(sequenceRuleParamsMap3);

        sequenceRuleParams.add(sequenceRuleParams1);
        sequenceRuleParams.add(sequenceRuleParams2);
        sequenceRuleParams.add(sequenceRuleParams3);
        ruleComplexParam.setSequenceRuleParams(sequenceRuleParams);
        ClientLog clientLog = null;
        boolean result = sequenceRuleServiceClickHouseManager.mathRuleSequenceCount(clientLog, ruleComplexParam);
        System.out.println("匹配结果为："+result);
        System.out.println("匹配步骤为："+ruleComplexParam.getSequenceRuleLastStep());

    }
}