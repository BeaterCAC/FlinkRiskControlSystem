package com.ruyuan.event.streaming.datagen;

import org.apache.commons.lang3.RandomStringUtils;

import java.io.BufferedWriter;
import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.math.BigDecimal;
import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.Random;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class MockDataUtils {

    static String[] provinceArray = {"北京", "上海", "武汉", "深圳", "香港", "澳门", "台湾","贵州","广州","山东"};


    public static String getResolution() {

        double random = Math.random();
        if (random > 0.3)
            return "1024*768";
        else
            return "2048*1024";
    }

    public static String getReleaseChannel() {
        double random = Math.random();
        if (random > 0.3)
            return "华为商店";
        else
            return "小米商店";
    }

    public static String getOsVersion() {
        double random = Math.random();
        if (random > 0.3)
            return "1.11.1";
        else
            return "2.11.2";
    }

    public static String getOsNameType() {
        double random = Math.random();
        if (random > 0.3)
            return "android";
        else
            return "ios";
    }

    public static String getDeviceType() {
        double random = Math.random();
        if (random > 0.4)
            return "IPHONE13";
        else
            return "HUAWEI-mete30";
    }

    public static String province() {
        double random = Math.random() * 22;
        return provinceArray[(int) (random % provinceArray.length)];
    }


    public static String getCarrier() {
        double random = Math.random();
        if (random > 0.4)
            return "中国电信";
        else
            return "中国移动";
    }

    public static String getAppVersionID() {
        return "1.14.2";
    }

    public static String getAppID() {
        return "v1000001";
    }

    public static String gender() {
        double random = Math.random();
        if (random > 0.4)
            return "男";
        else
            return "女";
    }

    public static int age() {
        double random = Math.random() * 70;
        return (int) (random % 100) + 18;
    }

    public static String country() {
        double random = Math.random();
        if (random > 0.25)
            return "中国";
        else
            return "其他";
    }



    //出价
    public static long bidPrice() {
        double random = Math.random() * 10000;
        return (long) (random % 10000);
    }

    //随机生产15位id
    public static String requestId() {
        return RandomStringUtils.random(15, "abcdefgABCDEFG123456789");
    }

    //设备id
    public static String deviceId() {
        return RandomStringUtils.random(10, "abcdefgABCDEFG123456789");
    }

    //操作系统
    public static String os() {
        double random = Math.random();
        if (random > 0.5)
            return "IOS";
        else
            return "ANDROID";
    }

    //网络类型
    public static String network() {
        double random = Math.random();
        if (random > 0.4)
            return "4G";
        else if (random > 0.1)
            return "WIFI";
        else
            return "3G";
    }

    public static String userId() {
        return RandomStringUtils.random(8, "abcdefgABCDEFG123456789");
    }

    public static String imei() {
        return RandomStringUtils.random(16, "abcdefgABCDEFG123456789");
    }

    public static String ruleIdGen() {
        return RandomStringUtils.random(8, "abcdefgABCDEFG123456789");
    }

    public static String sourceType() {
        double random = Math.random();
        if (random > 0.3)
            return "DSP";
        else
            return "ADX";
    }

    public static String bidType() {
        double random = Math.random();
        if (random > 0.4)
            return "CPC";
        else if (random > 0.13)
            return "CPM";
        else
            return "CPA";
    }

    public static long posId() {
        double random = Math.random();
        if (random > 0.74)
            return 3;
        else if (random > 0.33)
            return 6;
        else
            return 9;
    }

    public static long accountId() {
        double random = Math.random();
        if (random > 0.54)
            return 333;
        else if (random > 0.33)
            return 666;
        else
            return 999;
    }

    public static long unitId(long accountId) {
        int prefix = new Random(accountId).nextInt(10000);
        return prefix * 10 + new Random().nextInt(5);
    }

    public static long creativeId(long unitId) {
        int prefix = new Random(unitId).nextInt(10000);
        return prefix * 10 + new Random().nextInt(10);
    }

    //===============================================================
    /**
     * Login重复发送一条数据
     * */
    private static void dataGenLoginOneSendKafka() throws Exception {
        for (int i = 0; i < 50 ; i++) {
            String row_record = createLoginRow("1000002","李四");
            Thread.sleep(3000);
//            RecordMetadata recordMetadata = producer.send(new ProducerRecord<String, String>(Constants.RY_LOGIN, row_record)).get();
        }
    }

    /**
     * oper重复发送一条数据
     * */
    private static void dataGenOperOneSendKafka() throws Exception {
        for (int i = 0; i < 50 ; i++) {
            String row_record = createOperRow("1000008","高渐离");
            Thread.sleep(3000);
//            RecordMetadata recordMetadata = producer.send(new ProducerRecord<String, String>(Constants.RY_OPER, row_record)).get();
        }
    }

    /**
     * 批量生成Oper数据写到kafka
     * */
    private static void dataGenOperSendKafka(Integer dayNum) throws Exception {
        long start = System.currentTimeMillis();
        for (int i = 1; i <= dayNum; i++) {
            Thread.sleep(3000);
            String row_record = createOperRow(i);
//            RecordMetadata recordMetadata = producer.send(new ProducerRecord<String, String>(Constants.RY_OPER, row_record)).get();
        }
        long end = System.currentTimeMillis();
        System.out.println("计算耗时==" + (end - start) / 1000f);
    }

    /**
     * 批量生成login数据写到kafka
     * */
    private static void dataGenLoginSendKafka(Integer dayNum) throws Exception {
        long start = System.currentTimeMillis();
        for (int i = 1; i <= dayNum; i++) {
//            Thread.sleep(3000);
            String row_record = createLoginRow(i);
//            RecordMetadata recordMetadata = producer.send(new ProducerRecord<String, String>(Constants.RY_LOGIN, row_record)).get();
        }
        long end = System.currentTimeMillis();
        System.out.println("计算耗时==" + (end - start) / 1000f);
    }

    /**
     * 批量生成login数据写到本地磁盘
     * */
    private static void dataGenLoginSaveLocal(Integer dayNum) {
        for (int date = 20211215; date <= 20211215; date++) {
            String day = String.valueOf(date);
            int j = 1;
            String msg1 = "";
            long start = System.currentTimeMillis();
            for (int i = 1; i <= dayNum; i++) {
                String row_record = createLoginRow(i);
                msg1 += row_record;
                if (i / 1000 == j) {
                    j += 1;
                    create("D:\\develop_env\\workspace\\project_workspace\\bwrs\\datagen\\login\\" + "/" + day + ".txt", msg1, 10 * (int) MEG, true);
                    msg1 = "";
                    long end = System.currentTimeMillis();
                    System.out.println("计算耗时==" + (end - start) / 1000f + " seconds ,已经写入==" + i);
                }
            }
        }
    }

    /**
     * 批量生成Oper数据写到本地磁盘
     * */
    private static void dataGenOperSaveLocal(Integer dayNum) {
        for (int date = 20211215; date <= 20211215; date++) {
            System.out.println("...");
            String day = String.valueOf(date);
            int j = 1;
            String msg1 = "";
            long start = System.currentTimeMillis();
            for (int i = 1; i <= dayNum; i++) {
                String row_record = createLoginRow(i);
                msg1 += row_record;
                if (i / 1000 == j) {
                    j += 1;
                    create("D:\\develop_env\\workspace\\project_workspace\\bwrs\\datagen\\oper\\" + "/" + day + ".txt", msg1, 10 * (int) MEG, true);
                    msg1 = "";
                    long end = System.currentTimeMillis();
                    System.out.println("计算耗时===" + (end - start) / 1000f + " seconds ,已经写入==" + i);
                }
            }
        }
    }

    // 1024 2=1M
    public static final double MEG = (Math.pow(1024, 2));
    public static String firstName = "赵钱孙李周吴郑王冯陈褚卫蒋沈韩杨朱秦尤许何吕施张孔曹严华金魏陶姜戚谢邹喻柏水窦章云苏潘葛奚范彭郎鲁韦昌马苗凤花方俞任袁柳酆鲍史唐费廉岑薛雷贺倪汤滕殷罗毕郝邬安常乐于时傅皮卞齐康伍余元卜顾孟平黄和穆萧尹姚邵湛汪祁毛禹狄米贝明臧计伏成戴谈宋茅庞熊纪舒屈项祝董梁杜阮蓝闵席季麻强贾路娄危江童颜郭梅盛林刁钟徐邱骆高夏蔡田樊胡凌霍虞万支柯咎管卢莫经房裘缪干解应宗宣丁贲邓郁单杭洪包诸左石崔吉钮龚程嵇邢滑裴陆荣翁荀羊於惠甄魏加封芮羿储靳汲邴糜松井段富巫乌焦巴弓牧隗山谷车侯宓蓬全郗班仰秋仲伊宫宁仇栾暴甘钭厉戎祖武符刘姜詹束龙叶幸司韶郜黎蓟薄印宿白怀蒲台从鄂索咸籍赖卓蔺屠蒙池乔阴郁胥能苍双闻莘党翟谭贡劳逄姬申扶堵冉宰郦雍却璩桑桂濮牛寿通边扈燕冀郏浦尚农温别庄晏柴瞿阎充慕连茹习宦艾鱼容向古易慎戈廖庚终暨居衡步都耿满弘匡国文寇广禄阙东殴殳沃利蔚越夔隆师巩厍聂晁勾敖融冷訾辛阚那简饶空曾毋沙乜养鞠须丰巢关蒯相查后江红游竺权逯盖益桓公万俟司马上官欧阳夏侯诸葛闻人东方赫连皇甫尉迟公羊澹台公冶宗政濮阳淳于仲孙太叔申屠公孙乐正轩辕令狐钟离闾丘长孙慕容鲜于宇文司徒司空亓官司寇仉督子车颛孙端木巫马公西漆雕乐正壤驷公良拓拔夹谷宰父谷粱晋楚阎法汝鄢涂钦段干百里东郭南门呼延归海羊舌微生岳帅缑亢况后有琴梁丘左丘东门西门商牟佘佴伯赏南宫墨哈谯笪年爱阳佟第五言福百家姓续";
    public static String girl = "秀娟英华慧巧美娜静淑惠珠翠雅芝玉萍红娥玲芬芳燕彩春菊兰凤洁梅琳素云莲真环雪荣爱妹霞香月莺媛艳瑞凡佳嘉琼勤珍贞莉桂娣叶璧璐娅琦晶妍茜秋珊莎锦黛青倩婷姣婉娴瑾颖露瑶怡婵雁蓓纨仪荷丹蓉眉君琴蕊薇菁梦岚苑婕馨瑗琰韵融园艺咏卿聪澜纯毓悦昭冰爽琬茗羽希宁欣飘育滢馥筠柔竹霭凝晓欢霄枫芸菲寒伊亚宜可姬舒影荔枝思丽";
    public static String boy = "伟刚勇毅俊峰强军平保东文辉力明永健世广志义兴良海山仁波宁贵福生龙元全国胜学祥才发武新利清飞彬富顺信子杰涛昌成康星光天达安岩中茂进林有坚和彪博诚先敬震振壮会思群豪心邦承乐绍功松善厚庆磊民友裕河哲江超浩亮政谦亨奇固之轮翰朗伯宏言若鸣朋斌梁栋维启克伦翔旭鹏泽晨辰士以建家致树炎德行时泰盛雄琛钧冠策腾楠榕风航弘";
    public static String[] road = "重庆大厦,黑龙江路,十梅庵街,遵义路,湘潭街,瑞金广场,仙山街,仙山东路,仙山西大厦,白沙河路,赵红广场,机场路,民航街,长城南路,流亭立交桥,虹桥广场,长城大厦,礼阳路,风岗街,中川路,白塔广场,兴阳路,文阳街,绣城路,河城大厦,锦城广场,崇阳街,华城路,康城街,正阳路,和阳广场,中城路,江城大厦,顺城路,安城街,山城广场,春城街,国城路,泰城街,德阳路,明阳大厦,春阳路,艳阳街,秋阳路,硕阳街,青威高速,瑞阳街,丰海路,双元大厦,惜福镇街道,夏庄街道,古庙工业园,中山街,太平路,广西街,潍县广场,博山大厦,湖南路,济宁街,芝罘路,易州广场,荷泽四路,荷泽二街,荷泽一路,荷泽三大厦,观海二广场,广西支街,观海一路,济宁支街,莒县路,平度广场,明水路,蒙阴大厦,青岛路,湖北街,江宁广场,郯城街,天津路,保定街,安徽路,河北大厦,黄岛路,北京街,莘县路,济南街,宁阳广场,日照街,德县路,新泰大厦,荷泽路,山西广场,沂水路,肥城街,兰山路,四方街,平原广场,泗水大厦,浙江路,曲阜街,寿康路,河南广场,泰安路,大沽街,红山峡支路,西陵峡一大厦,台西纬一广场,台西纬四街,台西纬二路,西陵峡二街,西陵峡三路,台西纬三广场,台西纬五路,明月峡大厦,青铜峡路,台西二街,观音峡广场,瞿塘峡街,团岛二路,团岛一街,台西三路,台西一大厦,郓城南路,团岛三街,刘家峡路,西藏二街,西藏一广场,台西四街,三门峡路,城武支大厦,红山峡路,郓城北广场,龙羊峡路,西陵峡街,台西五路,团岛四街,石村广场,巫峡大厦,四川路,寿张街,嘉祥路,南村广场,范县路,西康街,云南路,巨野大厦,西江广场,鱼台街,单县路,定陶街,滕县路,钜野广场,观城路,汶上大厦,朝城路,滋阳街,邹县广场,濮县街,磁山路,汶水街,西藏路,城武大厦,团岛路,南阳街,广州路,东平街,枣庄广场,贵州街,费县路,南海大厦,登州路,文登广场,信号山支路,延安一街,信号山路,兴安支街,福山支广场,红岛支大厦,莱芜二路,吴县一街,金口三路,金口一广场,伏龙山路,鱼山支街,观象二路,吴县二大厦,莱芜一广场,金口二街,海阳路,龙口街,恒山路,鱼山广场,掖县路,福山大厦,红岛路,常州街,大学广场,龙华街,齐河路,莱阳街,黄县路,张店大厦,祚山路,苏州街,华山路,伏龙街,江苏广场,龙江街,王村路,琴屿大厦,齐东路,京山广场,龙山路,牟平街,延安三路,延吉街,南京广场,东海东大厦,银川西路,海口街,山东路,绍兴广场,芝泉路,东海中街,宁夏路,香港西大厦,隆德广场,扬州街,郧阳路,太平角一街,宁国二支路,太平角二广场,天台东一路,太平角三大厦,漳州路一路,漳州街二街,宁国一支广场,太平角六街,太平角四路,天台东二街,太平角五路,宁国三大厦,澳门三路,江西支街,澳门二路,宁国四街,大尧一广场,咸阳支街,洪泽湖路,吴兴二大厦,澄海三路,天台一广场,新湛二路,三明北街,新湛支路,湛山五街,泰州三广场,湛山四大厦,闽江三路,澳门四街,南海支路,吴兴三广场,三明南路,湛山二街,二轻新村镇,江南大厦,吴兴一广场,珠海二街,嘉峪关路,高邮湖街,湛山三路,澳门六广场,泰州二路,东海一大厦,天台二路,微山湖街,洞庭湖广场,珠海支街,福州南路,澄海二街,泰州四路,香港中大厦,澳门五路,新湛三街,澳门一路,正阳关街,宁武关广场,闽江四街,新湛一路,宁国一大厦,王家麦岛,澳门七广场,泰州一路,泰州六街,大尧二路,青大一街,闽江二广场,闽江一大厦,屏东支路,湛山一街,东海西路,徐家麦岛函谷关广场,大尧三路,晓望支街,秀湛二路,逍遥三大厦,澳门九广场,泰州五街,澄海一路,澳门八街,福州北路,珠海一广场,宁国二路,临淮关大厦,燕儿岛路,紫荆关街,武胜关广场,逍遥一街,秀湛四路,居庸关街,山海关路,鄱阳湖大厦,新湛路,漳州街,仙游路,花莲街,乐清广场,巢湖街,台南路,吴兴大厦,新田路,福清广场,澄海路,莆田街,海游路,镇江街,石岛广场,宜兴大厦,三明路,仰口街,沛县路,漳浦广场,大麦岛,台湾街,天台路,金湖大厦,高雄广场,海江街,岳阳路,善化街,荣成路,澳门广场,武昌路,闽江大厦,台北路,龙岩街,咸阳广场,宁德街,龙泉路,丽水街,海川路,彰化大厦,金田路,泰州街,太湖路,江西街,泰兴广场,青大街,金门路,南通大厦,旌德路,汇泉广场,宁国路,泉州街,如东路,奉化街,鹊山广场,莲岛大厦,华严路,嘉义街,古田路,南平广场,秀湛路,长汀街,湛山路,徐州大厦,丰县广场,汕头街,新竹路,黄海街,安庆路,基隆广场,韶关路,云霄大厦,新安路,仙居街,屏东广场,晓望街,海门路,珠海街,上杭路,永嘉大厦,漳平路,盐城街,新浦路,新昌街,高田广场,市场三街,金乡东路,市场二大厦,上海支路,李村支广场,惠民南路,市场纬街,长安南路,陵县支街,冠县支广场,小港一大厦,市场一路,小港二街,清平路,广东广场,新疆路,博平街,港通路,小港沿,福建广场,高唐街,茌平路,港青街,高密路,阳谷广场,平阴路,夏津大厦,邱县路,渤海街,恩县广场,旅顺街,堂邑路,李村街,即墨路,港华大厦,港环路,馆陶街,普集路,朝阳街,甘肃广场,港夏街,港联路,陵县大厦,上海路,宝山广场,武定路,长清街,长安路,惠民街,武城广场,聊城大厦,海泊路,沧口街,宁波路,胶州广场,莱州路,招远街,冠县路,六码头,金乡广场,禹城街,临清路,东阿街,吴淞路,大港沿,辽宁路,棣纬二大厦,大港纬一路,贮水山支街,无棣纬一广场,大港纬三街,大港纬五路,大港纬四街,大港纬二路,无棣二大厦,吉林支路,大港四街,普集支路,无棣三街,黄台支广场,大港三街,无棣一路,贮水山大厦,泰山支路,大港一广场,无棣四路,大连支街,大港二路,锦州支街,德平广场,高苑大厦,长山路,乐陵街,临邑路,嫩江广场,合江路,大连街,博兴路,蒲台大厦,黄台广场,城阳街,临淄路,安邱街,临朐路,青城广场,商河路,热河大厦,济阳路,承德街,淄川广场,辽北街,阳信路,益都街,松江路,流亭大厦,吉林路,恒台街,包头路,无棣街,铁山广场,锦州街,桓台路,兴安大厦,邹平路,胶东广场,章丘路,丹东街,华阳路,青海街,泰山广场,周村大厦,四平路,台东西七街,台东东二路,台东东七广场,台东西二路,东五街,云门二路,芙蓉山村,延安二广场,云门一街,台东四路,台东一街,台东二路,杭州支广场,内蒙古路,台东七大厦,台东六路,广饶支街,台东八广场,台东三街,四平支路,郭口东街,青海支路,沈阳支大厦,菜市二路,菜市一街,北仲三路,瑞云街,滨县广场,庆祥街,万寿路,大成大厦,芙蓉路,历城广场,大名路,昌平街,平定路,长兴街,浦口广场,诸城大厦,和兴路,德盛街,宁海路,威海广场,东山路,清和街,姜沟路,雒口大厦,松山广场,长春街,昆明路,顺兴街,利津路,阳明广场,人和路,郭口大厦,营口路,昌邑街,孟庄广场,丰盛街,埕口路,丹阳街,汉口路,洮南大厦,桑梓路,沾化街,山口路,沈阳街,南口广场,振兴街,通化路,福寺大厦,峄县路,寿光广场,曹县路,昌乐街,道口路,南九水街,台湛广场,东光大厦,驼峰路,太平山,标山路,云溪广场,太清路".split(",");
    public static String[] cities = "北京市,上海市,天津市,重庆市,杭州市,广州市,南京市,武汉市,成都市,西安市".split(",");

    /**
     * 生成指定范围的整数
     * start:开始
     * end：结束
     * */
    public static int getNum(int start, int end) {
        return (int) (Math.random() * (end - start + 1) + start);
    }

    // userid 用户ID 初始值
    public static final Integer userIdNo = 50000;

    /**
     * 按范围生成随机整数
     * */
    public static int getRandNum(int max, int min) {
        Random random = new Random();
        int number = random.nextInt(max) % (max - min + 1) + min;
        return number;
    }


    /**
     * 生成指定长度的字母和数字随机组合
     */
    public static String getRandomNumAndCharacters(int length) {
        Random random = new Random();
        String str = null;
        do {
            str = new String();
            for (int i = 0; i < length; i++) {
                //随机生成true，false
                boolean b = random.nextBoolean();
                if (b) {
                    int choice = random.nextBoolean() ? 65 : 97;//随机到65：大写字母  97：小写字母
                    str += (char) (choice + random.nextInt(26));
                } else {
                    str += String.valueOf(random.nextInt(10));
                }
            }
        } while (validate(str));//验证是否为字母和数字的组合
        return str;
    }


    /**
     * 验证产生的随机字母数字组合是否是纯数字或者存字母
     * @return true:纯字母或者纯数字组成；false：不是纯字母或者纯数字组成
     */
    public static boolean validate(String str) {
        Pattern pattern = Pattern.compile("^([0-9]+)|([A-Za-z]+)$");
        Matcher matcher = pattern.matcher(str);
        return matcher.matches();
    }

    /**
     * 随机生成IP地址
     * */
    public static String getRandomIp() {
        // ip范围
        int[][] range = {{607649792, 608174079}, // 36.56.0.0-36.63.255.255
                {1038614528, 1039007743}, // 61.232.0.0-61.237.255.255
                {1783627776, 1784676351}, // 106.80.0.0-106.95.255.255
                {2035023872, 2035154943}, // 121.76.0.0-121.77.255.255
                {2078801920, 2079064063}, // 123.232.0.0-123.235.255.255
                {-1950089216, -1948778497}, // 139.196.0.0-139.215.255.255
                {-1425539072, -1425014785}, // 171.8.0.0-171.15.255.255
                {-1236271104, -1235419137}, // 182.80.0.0-182.92.255.255
                {-770113536, -768606209}, // 210.25.0.0-210.47.255.255
                {-569376768, -564133889}, // 222.16.0.0-222.95.255.255
        };
        Random rdint = new Random();
        int index = rdint.nextInt(10);
        String ip = num2ip(range[index][0] + new Random().nextInt(range[index][1] - range[index][0]));
        return ip;
    }

    /**
     * 将十进制转换成ip地址
     */
    public static String num2ip(int ip) {
        int[] b = new int[4];
        String x = "";
        b[0] = (int) ((ip >> 24) & 0xff);
        b[1] = (int) ((ip >> 16) & 0xff);
        b[2] = (int) ((ip >> 8) & 0xff);
        b[3] = (int) (ip & 0xff);
        x = Integer.toString(b[0]) + "." + Integer.toString(b[1]) + "." + Integer.toString(b[2]) + "." + Integer.toString(b[3]);
        return x;
    }


    /**
     * 生成中文名称
     */
    public static String name_sex = "";

    public static String getChineseName() {

        int index = getNum(0, firstName.length() - 1);
        String first = firstName.substring(index, index + 1);
        int sex = getNum(0, 1);
        String str = boy;
        int length = boy.length();
        if (sex == 0) {
            str = girl;
            length = girl.length();
            name_sex = "女";
        } else {
            name_sex = "男";
        }
        index = getNum(0, length - 1);
        String second = str.substring(index, index + 1);
        int hasThird = getNum(0, 1);
        String third = "";
        if (hasThird == 1) {
            index = getNum(0, length - 1);
            third = str.substring(index, index + 1);
        }
        return first + second + third;
    }

    /**
     * 生成地址
     */
    public static String getRoad() {
        int index = getNum(0, road.length - 1);
        String first = road[index];
        String second = String.valueOf(getNum(11, 150)) + "号";
        String third = "-" + getNum(1, 20) + "-" + getNum(1, 10);
        return first + second + third;
    }


    /**
     * @param MinLon：最小经度 MaxLon： 最大经度   MinLat：最小纬度   MaxLat：最大纬度    type：设置返回经度还是纬度
     * @Title: randomLonLat
     * @Description: 在矩形内随机生成经纬度
     */
    public static String randomLonLat(double MinLon, double MaxLon, double MinLat, double MaxLat, String type) {
        Random random = new Random();
        BigDecimal db = new BigDecimal(Math.random() * (MaxLon - MinLon) + MinLon);
        String lon = db.setScale(6, BigDecimal.ROUND_HALF_UP).toString();// 小数后6位
        db = new BigDecimal(Math.random() * (MaxLat - MinLat) + MinLat);
        String lat = db.setScale(6, BigDecimal.ROUND_HALF_UP).toString();
        if (type.equals("Lon")) {
            return lon;//经度
        } else if(type.equals("Lat")) {
            return lat; //纬度
        } else {
            return lon+","+lat;
        }
    }
    /**
     * 在此区间内随机生成一个日期，日期格式按format生成
     */
    public static String randomDate(String beginDate, String endDate, SimpleDateFormat format) {
        try {
            Date start = format.parse(beginDate);// 开始日期  
            Date end = format.parse(endDate);// 结束日期  
            if (start.getTime() >= end.getTime()) {
                return null;
            }
            long date = random(start.getTime(), end.getTime());

            return format.format(new Date(date));
        } catch (Exception e) {
            e.printStackTrace();
        }
        return null;
    }

    /**
     * 在此区间内随机生成一个日期，日期格式按format生成
     */
    public static Long randomDateDetail(String beginDate, String endDate, SimpleDateFormat format) {
        try {
            Date start = format.parse(beginDate);// 开始日期  
            Date end = format.parse(endDate);// 结束日期  
            if (start.getTime() >= end.getTime()) {
                return null;
            }
            long date = random(start.getTime(), end.getTime());

            return new Date(date).getTime();
        } catch (Exception e) {
            e.printStackTrace();
        }
        return null;
    }


    public static long random(long begin, long end) {
        long rtnn = begin + (long) (Math.random() * (end - begin));
        if (rtnn == begin || rtnn == end) {
            return random(begin, end);
        }
        return rtnn;
    }


    /**
     * 返回手机号码
     */

    public static String[] telFirst = "134,135,136,137,138,139,150,151,152,157,158,159,130,131,132,155,156,133,153".split(",");
    public static String getTel() {
        int index = getNum(0, telFirst.length - 1);
        String first = telFirst[index];
        String second = String.valueOf(getNum(1, 888) + 10000).substring(1);
        String thrid = String.valueOf(getNum(1, 9100) + 10000).substring(1);
        return first + second + thrid;
    }


    public static String createOperRow(String id,String name) {
        // userid
        String c01 = id;// 01.userid--用户id
        // 城市
        String c02 = cities[getRandNum(9, 0)] + getRoad();
        // 姓名
        String c03 = name;
        // 时间
        SimpleDateFormat sdf1 = new SimpleDateFormat("yyyyMMdd");

        SimpleDateFormat sdf2 = new SimpleDateFormat("yyyyMMddHHmmss");

        String row = "{" +
                "\"MESSAGETYPE\" : \"oper\"," +
                "\"IMEI\" : \"IMEI" + 60001 + "\"," +
                "\"ADDRESS\" : \"" + c02 + "\"," +
                "\"USERNAME\" : \"" + c03 + "\"," +
                "\"CHANNELID\" : \"0" + getRandNum(99, 10) + "\"," +
                "\"USERNO\" : \"VIP" + c01 + "\"," +
                "\"OPERTIME\" : \"" + randomDate("20190217000000", "20200217000000", sdf2) + "\"," +
                "\"SESSIONID\" : \"" + getRandomNumAndCharacters(32) + "\"," +
                "\"OPERID\" :  \"" + 57 + "\"," +
                "\"TELNO\" :  \"" + getTel() + "\"," +
                "\"GPS\" :  \"" + randomLonLat(3.51, 53.33, 73.33, 135.05, "Lon+lat") + "\"," +
                "\"DATE\" : \"" + randomDate("20190217", "20200217", sdf1) + "\"" +
                "}" + "\n";
        return row;
    }

    /**
     * 生成单行操作记录
     */
    public static String createOperRow(int n) {
        // userid
        String c01 = (userIdNo + n) + "";// 01.userid--用户id
        // 城市
        String c02 = cities[getRandNum(9, 0)] + getRoad();
        // 姓名
        String c03 = getChineseName();
        // 时间
        SimpleDateFormat sdf1 = new SimpleDateFormat("yyyyMMdd");

        SimpleDateFormat sdf2 = new SimpleDateFormat("yyyyMMddHHmmss");

        String row = "{" +
                "\"MESSAGETYPE\" : \"oper\"," +
                "\"IMEI\" : \"IMEI" + c01 + "\"," +
                "\"ADDRESS\" : \"" + c02 + "\"," +
                "\"USERNAME\" : \"" + c03 + "\"," +
                "\"CHANNELID\" : \"0" + getRandNum(99, 10) + "\"," +
                "\"USERNO\" : \"VIP" + c01 + "\"," +
                "\"OPERTIME\" : \"" + randomDate("20190217000000", "20200217000000", sdf2) + "\"," +
                "\"SESSIONID\" : \"" + getRandomNumAndCharacters(32) + "\"," +
                "\"OPERID\" :  \"" + getRandNum(5, 1) + "\"," +
                "\"TELNO\" :  \"" + getTel() + "\"," +
                "\"GPS\" :  \"" + randomLonLat(3.51, 53.33, 73.33, 135.05, "Lon+lat") + "\"," +
                "\"DATE\" : \"" + randomDate("20190217", "20200217", sdf1) + "\"" +
                "}" + "\n";
        return row;
    }

    /**
     * 生成login数据
     * */
    public static String createLoginRow(int n) {
        // IMEI 设备识别码
        String c01 = (userIdNo + n) + "";
        // 城市
        String c02 = cities[getRandNum(9, 0)] + getRoad();
        // 姓名
        String c03 = getChineseName();
        // 时间
        SimpleDateFormat sdf1 = new SimpleDateFormat("yyyyMMdd");

        SimpleDateFormat sdf2 = new SimpleDateFormat("yyyyMMddHHmmss");

        String row = "{" +
                "\"MESSAGETYPE\" : \"login\"," +
                "\"IMEI\" : \"IMEI" + c01 + "\"," +
                "\"ADDRESS\" : \"" + c02 + "\"," +
                "\"USERNAME\" : \"" + c03 + "\"," +
                "\"USERNO\" : \"VIP" + c01 + "\"," +
                "\"LOGINDETAILTIME\" : \"" + randomDate("20190217000000", "20200217000000", sdf2) + "\"," +
                "\"SESSIONID\" : \"" + getRandomNumAndCharacters(32) + "\"," +
                "\"IP\" :  \"" + getRandomIp() + "\"," +
                "\"GPS\" :  \"" + randomLonLat(3.51, 53.33, 73.33, 135.05, "Lon+lat") + "\"," +
                "\"LOGINTIME\" : \"" + randomDate("20190217", "20200217", sdf1) + "\"" +
                "}" + "\n";
        return row;
    }

    public static String createLoginRow(String id,String name) {
        // IMEI 设备识别码
        String c01 = id;
        // 城市
        String c02 = cities[getRandNum(9, 0)] + getRoad();
        // 姓名
        String c03 = name;
        // 时间
        SimpleDateFormat sdf1 = new SimpleDateFormat("yyyyMMdd");

        SimpleDateFormat sdf2 = new SimpleDateFormat("yyyyMMddHHmmss");

        String row = "{" +
                "\"MESSAGETYPE\" : \"login\"," +
                "\"IMEI\" : \"IMEI" + c01 + "\"," +
                "\"ADDRESS\" : \"" + c02 + "\"," +
                "\"USERNAME\" : \"" + c03 + "\"," +
                "\"USERNO\" : \"VIP" + c01 + "\"," +
                "\"LOGINDETAILTIME\" : \"" + randomDate("20190217000000", "20200217000000", sdf2) + "\"," +
                "\"SESSIONID\" : \"" + getRandomNumAndCharacters(32) + "\"," +
                "\"IP\" :  \"" + getRandomIp() + "\"," +
                "\"GPS\" :  \"" + randomLonLat(3.51, 53.33, 73.33, 135.05, "Lon+lat") + "\"," +
                "\"LOGINTIME\" : \"" + randomDate("20190217", "20200217", sdf1) + "\"" +
                "}" + "\n";
        return row;
    }

    /**
     * 生成文件
     */
    public static void create(String filename, String records, int bufSize,boolean flag) {
        File file = null;
        BufferedWriter bufferedWriter = null;
        FileWriter writer = null;
        try {
            file = new File(filename);
            if (!file.exists()) {
                file.createNewFile();
            }
            writer = new FileWriter(file, flag);
            bufferedWriter = new BufferedWriter(writer, bufSize);

            bufferedWriter.write(records);
            bufferedWriter.flush();
            bufferedWriter.close();
            writer.close();
        } catch (IOException e) {
            e.printStackTrace();
        } finally {
            try {
                bufferedWriter.close();
                writer.close();
            } catch (IOException e) {
                e.printStackTrace();
            }
        }
    }

    public static String getLocale() {
        return "en_US";
    }

    public static Long getBirthyear() {
        return randomDate("1960-01-01", "2010-03-01").getTime();
    }

    public static Date randomDate(String beginDate, String endDate) {
        try {
            SimpleDateFormat format = new SimpleDateFormat("yyyy-MM-dd");
            Date start = format.parse(beginDate);// 构造开始日期
            Date end = format.parse(endDate);// 构造结束日期
            // getTime()表示返回自 1970 年 1 月 1 日 00:00:00 GMT 以来此 Date 对象表示的毫秒数。
            if (start.getTime() >= end.getTime()) {
                return null;
            }
            long date = randomDate2(start.getTime(), end.getTime());

            return new Date(date);
        } catch (Exception e) {
            e.printStackTrace();
        }
        return null;
    }

    private static long randomDate2(long begin, long end) {
        long rtn = begin + (long) (Math.random() * (end - begin));
        // 如果返回的是开始时间和结束时间，则递归调用本函数查找随机值
        if (rtn == begin || rtn == end) {
            return randomDate2(begin, end);
        }
        return rtn;
    }

    public static String getCity() {
        return cities[getRandNum(9,0)];
    }

    public static String getTimeZone() {
        return "420";
    }
}