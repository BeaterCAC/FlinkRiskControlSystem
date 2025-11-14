package com.ruyuan.ingestion.kafka.consumer;

import com.ruyuan.ingestion.common.Persistable;
import com.ruyuan.ingestion.parser.hbase.HBaseEventAttendeesParser;
import com.ruyuan.ingestion.sink.HBaseWriter;

public class EventAttendeesConsumer extends BaseConsumer {

    @Override
    protected String getKafkaTopic() {
        return "event_attendees";
    }

    @Override
    protected Boolean getKafkaAutoCommit() {
        return false;
    }

    @Override
    protected String getKafkaConsumerGrp() {
        return "eventAttendeesConsumer"+getKafkaTopic();
    }

    @Override
    protected int getMaxPollIntervalMillis() {
        return 20000;
    }

    @Override
    protected int getMaxPollRecords() {
        return 10000;
    }

    @Override
    protected Persistable[] getWrites() {
        return new Persistable[]{
                new HBaseWriter("ry_events_db:event_attendee",new HBaseEventAttendeesParser())
        };
    }
}
