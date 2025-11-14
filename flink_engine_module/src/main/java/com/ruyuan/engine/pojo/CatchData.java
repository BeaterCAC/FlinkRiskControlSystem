package com.ruyuan.engine.pojo;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.ToString;
import java.util.Map;

@Data
@NoArgsConstructor
@AllArgsConstructor
@ToString
public class CatchData {
    private String userId;

    private String cacheId;

    /**
     * String1 -> startTime+EndTime+insertTime(缓存保存的时间)
     * String2 -> sequenceResult
     * */
    private Map<String,String> redisCacheMap;
}
