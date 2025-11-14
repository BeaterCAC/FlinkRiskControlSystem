package com.ruyuan.engine.utils;
import com.ruyuan.engine.pojo.RuleEventExecuteParam;
import org.junit.Test;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.util.HashMap;

import static org.junit.Assert.*;

public class CombinationServiceUtilsTest {


    @Test
    public void genSearchCombinationSql() throws Exception {
        RuleEventExecuteParam ruleEventExecuteParam = new RuleEventExecuteParam();
        ruleEventExecuteParam.setEventId("M");
        HashMap<String,String> properties = new HashMap<>();
        properties.put("tagCondition1","tagValue1");
        properties.put("tagCondition2","tagValue2");
        ruleEventExecuteParam.setProperties(properties);
        ruleEventExecuteParam.setEventStartTime(0L);
        ruleEventExecuteParam.setEventEndTime(Long.MAX_VALUE);
        String sql = CombinationServiceUtils.GenSearchCombinationSql("2A7eGfG1", ruleEventExecuteParam);
        Connection connection = ClickHouseUtils.getConnection();
        PreparedStatement preparedStatement = connection.prepareStatement(sql);
        System.out.println(sql);
    }
}