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
public class ClientLog {
    private String userNo;
    private String userName;
    private String appId;
    private String appVersion;
    private String carrier;
    private String imei;
    private String deviceType;
    private String ip;
    private String netType;
    private String osName;
    private String osVersion;
    private String sessionId;
    private String detailTime;
    private String eventId;
    private String eventType;
    private String createTime;
    private String gps;
    private String addr;
    private Map<String,String> properties;
}
