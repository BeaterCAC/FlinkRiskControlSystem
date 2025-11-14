package com.ruyuan.engine.cache;
import com.ruyuan.engine.pojo.CatchData;
import java.util.Map;

/**
 * 缓存实现接口
 * */
public interface CacheManager {
    public CatchData getCacheData(String key);
    public boolean addCacheData(CatchData data);
    public boolean addCacheData(String key, Map<String,String> data);
    public void delCacheDataByMapKey(String primaryKey,String mapKey);
}
