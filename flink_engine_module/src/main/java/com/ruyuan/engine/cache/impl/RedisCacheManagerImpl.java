package com.ruyuan.engine.cache.impl;

import com.ruyuan.engine.cache.CacheManager;
import com.ruyuan.engine.pojo.CatchData;
import com.ruyuan.engine.pojo.RuleComplexParam;
import com.ruyuan.engine.utils.Configuration;
import com.ruyuan.engine.utils.RedisUtils;
import com.ruyuan.engine.utils.RuleCommonProcessUtils;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import redis.clients.jedis.Jedis;

import java.util.Map;

/**
 * key-value
 *
 * key => userId+catchId
 * value => Map<String1,String2>
 *      * String1 -> startTime:EndTime:insertTime(缓存保存的时间)
 *      * String2 -> sequenceResult
 * 后面要通过缓存的时间来判断缓存内容的有效性
 * */
public class RedisCacheManagerImpl implements CacheManager {

    Jedis jedis;
    Long ttl;

    public RedisCacheManagerImpl() {
        jedis = RedisUtils.getJedis();
        Config load = ConfigFactory.load();
        ttl = load.getLong(Configuration.REDIS_CACHE_TTL);
    }

    /**
     * 获取缓存数据
     * */
    @Override
    public CatchData getCacheData(String key) {
        Map<String, String> cacheMap = jedis.hgetAll(key);
        //组织成CatchData并且返回
        return RuleCommonProcessUtils.generateRedisCatchResult(key,cacheMap);
    }

    /**
     * 添加缓存数据
     * */
    @Override
    public boolean addCacheData(CatchData data) {
        try {
            jedis.hset(RuleCommonProcessUtils.generateKey(data.getUserId(),data.getCacheId()),data.getRedisCacheMap());
            //设置过期时间针对Map
//            jedis.expire(RuleCommonProcessUtils.generateKey(data.getUserId(),data.getCacheId()),ttl.intValue());
        }catch (Exception e) {
            jedis.close();
            return false;
        }
        return true;
    }

    @Override
    public boolean addCacheData(String key, Map<String, String> data) {
        try {
            jedis.hset(key,data);
//            jedis.expire(RuleCommonProcessUtils.generateKey(key),ttl.intValue());
        }catch (Exception e) {
            jedis.close();
            return false;
        }
        return true;
    }

    /**
     * key-map
     * 删除hashMap缓存中的数据
     * */
    @Override
    public void delCacheDataByMapKey(String primaryKey,String mapKey) {
        jedis.hdel(primaryKey,mapKey);
    }
}
