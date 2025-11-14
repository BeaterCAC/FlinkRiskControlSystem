package com.ruyuan.ingestion.parser.hbase;

import com.ruyuan.ingestion.parser.TrainParser;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.util.Bytes;

public class HBaseTrainParser extends TrainParser<Put> {
    @Override
    public Put parse(String[] fields) {
        //user,event,invited,timestamp,interested,not_interested
        Put p = new Put(Bytes.toBytes(fields[0]+ ','+fields[1]));
        p = p.addColumn(Bytes.toBytes("eu"),Bytes.toBytes("user"),Bytes.toBytes(fields[0]));
        p = p.addColumn(Bytes.toBytes("eu"),Bytes.toBytes("event"),Bytes.toBytes(fields[1]));
        p = p.addColumn(Bytes.toBytes("eu"),Bytes.toBytes("invited"),Bytes.toBytes(fields[2]));
        p = p.addColumn(Bytes.toBytes("eu"),Bytes.toBytes("timestamp"),Bytes.toBytes(fields[3]));
        p = p.addColumn(Bytes.toBytes("eu"),Bytes.toBytes("interested"),Bytes.toBytes(fields[4]));
        p = p.addColumn(Bytes.toBytes("eu"),Bytes.toBytes("not_interested"),Bytes.toBytes(fields[5]));
        return p;
    }
}
