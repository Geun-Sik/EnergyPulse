package dev.energy;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.time.*;
import java.time.format.DateTimeFormatter;
import java.util.*;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.eventtime.*;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.*;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

public final class EnergyJob {
    static final long HOUR=3600000L, DELAY=15*60000L;
    static final OutputTag<String> LATE=new OutputTag<String>("late") {};
    static final ObjectMapper JSON=new ObjectMapper();
    static String required(String k){var v=System.getenv(k);if(v==null||v.isBlank())throw new IllegalArgumentException("Missing "+k);return v;}
    static String local(long ms){return Instant.ofEpochMilli(ms).atZone(ZoneId.of("Asia/Seoul")).format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));}
    public static class Event {
        public long event_ms; public double demand_mw; public double operating_reserve_mw;
        public Event(){}
    }
    public static class Hour {
        public int count,alerts;public double sum,min=Double.POSITIVE_INFINITY,max=Double.NEGATIVE_INFINITY,reserve=Double.POSITIVE_INFINITY;
        public Hour(){}
    }
    public static void main(String[] args)throws Exception{
        Configuration cfg=new Configuration();
        cfg.setString("taskmanager.memory.network.min","32m");
        cfg.setString("taskmanager.memory.network.max","32m");
        cfg.setString("taskmanager.memory.managed.size","32m");
        cfg.setString("taskmanager.numberOfTaskSlots","1");
        cfg.setString("jobmanager.rpc.address","localhost");
        cfg.setString("rest.port","0");
        var env=StreamExecutionEnvironment.createLocalEnvironment(1,cfg);
        env.setRuntimeMode(RuntimeExecutionMode.STREAMING);env.setParallelism(1);
        var source=KafkaSource.<String>builder().setBootstrapServers(required("KAFKA_BOOTSTRAP"))
            .setTopics(required("ENERGY_TOPIC")).setGroupId("energypulse-"+required("ENERGY_RUN"))
            .setStartingOffsets(OffsetsInitializer.earliest()).setBounded(OffsetsInitializer.latest())
            .setValueOnlyDeserializer(new SimpleStringSchema()).build();
        var events=env.fromSource(source,WatermarkStrategy.noWatermarks(),"KPX Kafka bounded replay")
            .map(s->JSON.readValue(s,Event.class)).returns(Event.class)
            .assignTimestampsAndWatermarks(WatermarkStrategy.<Event>forGenerator(ctx->new WatermarkGenerator<Event>(){
                long max=Long.MIN_VALUE+DELAY+1;
                public void onEvent(Event e,long ts,WatermarkOutput out){max=Math.max(max,ts);out.emitWatermark(new Watermark(max-DELAY-1));}
                public void onPeriodicEmit(WatermarkOutput out){}
            }).withTimestampAssigner((e,ts)->e.event_ms));
        var emitted=events.keyBy(e->Math.floorDiv(e.event_ms,HOUR)).process(new Aggregate(required("ENERGY_RUN")));
        emitted.sinkTo(new ClickSink("stream_hour")).name("ClickHouse hour sink");
        emitted.getSideOutput(LATE).sinkTo(new ClickSink("stream_late")).name("ClickHouse late sink");
        env.execute("EnergyPulse real KPX bounded event-time replay");
    }
    static class Aggregate extends KeyedProcessFunction<Long,Event,String>{
        final String run;transient MapState<Long,Boolean> seen;transient ValueState<Hour> stat;
        Aggregate(String run){this.run=run;}
        @Override public void open(org.apache.flink.api.common.functions.OpenContext ctx)throws Exception{
            seen=getRuntimeContext().getMapState(new MapStateDescriptor<>("seen",Long.class,Boolean.class));
            stat=getRuntimeContext().getState(new ValueStateDescriptor<>("hour",Hour.class));
        }
        @Override public void processElement(Event e,Context ctx,Collector<String> out)throws Exception{
            long end=(ctx.getCurrentKey()+1)*HOUR;
            if(ctx.timerService().currentWatermark()>=end-1){
                ctx.output(LATE,JSON.writeValueAsString(Map.of("run_id",run,"event_ms",e.event_ms,"event_ts",local(e.event_ms),"version",System.currentTimeMillis())));
                return;
            }
            if(seen.contains(e.event_ms))return;
            seen.put(e.event_ms,true);Hour h=stat.value();if(h==null)h=new Hour();
            h.count++;h.sum+=e.demand_mw;h.min=Math.min(h.min,e.demand_mw);h.max=Math.max(h.max,e.demand_mw);
            h.reserve=Math.min(h.reserve,e.operating_reserve_mw);if(e.operating_reserve_mw<5000)h.alerts++;
            stat.update(h);ctx.timerService().registerEventTimeTimer(end-1);
        }
        @Override public void onTimer(long ts,OnTimerContext ctx,Collector<String> out)throws Exception{
            Hour h=stat.value();if(h==null)return;
            var row=new LinkedHashMap<String,Object>();row.put("run_id",run);row.put("hour",local(ctx.getCurrentKey()*HOUR));
            row.put("samples",h.count);row.put("avg_mw",h.sum/h.count);row.put("min_mw",h.min);row.put("max_mw",h.max);
            row.put("min_operating_reserve_mw",h.reserve);row.put("alerts",h.alerts);row.put("version",System.currentTimeMillis());
            out.collect(JSON.writeValueAsString(row));stat.clear();seen.clear();
        }
    }
}