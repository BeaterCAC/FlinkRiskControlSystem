package com.ruyuan.engine.service;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.Assert.*;


public class ClickHouseServerTest {

    public static void main(String[] args) {
        //基于正则表达式匹配满足的最大次数
//        String sequenceStr = "1452054000535145454";
        String sequenceStr = "a-b-c-d-a";

        /**
         * 针对通过sql查询clickhouse返回的结果，与所有的事件类型进行匹配
         *   CombinationRuleParam.getRuleEventParams() -> 获取所有事件的eventId
         *   List<String> eventIds;
         *   然后再将eventIds与clickhouse查询的结果匹配，返回字符串
         *   E C F E 判断是否存在于eventIds，如果存在就返回所对应的下标
         *   0（+1）
         *   1 0 0 1 22 11 1133 33 20 1500
         * */

        String pattern1;
        pattern1 = "1.*2.*10";  //做过1，任意事件后做过3，任意事件后做过10
        pattern1 = "1(\\d{5})2"; //做过1和2，1和2的中间隔了5个任意的事件
        pattern1 = "1(?!5).*3"; //做过1后面又做过3，但是中间不能发生5
        pattern1 = "1(?=[45]).*2"; //做过1，接着做过4或者5，再经过任意事件做过2
        pattern1 = "a";

        Pattern r = Pattern.compile(pattern1);
        Matcher matcher = r.matcher(sequenceStr);
        int count =0;
        while (matcher.find()) {
            count++;
        }
        System.out.println(count);


    }

}