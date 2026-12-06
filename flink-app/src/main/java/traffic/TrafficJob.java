package traffic;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.*;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.datastream.*;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.apache.kafka.clients.producer.ProducerRecord;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;

public class TrafficJob {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final OutputTag<TrafficEvent> LATE = new OutputTag<TrafficEvent>("late-analytics") {};

    public static void main(String[] args) throws Exception {
        Map<String,String> options = new HashMap<>();
        for (int i=0;i<args.length;i+=2) {
            if (i+1==args.length || !args[i].startsWith("--")) throw new IllegalArgumentException("Use --option value pairs");
            options.put(args[i].substring(2),args[i+1]);
        }
        String mode=options.getOrDefault("offset","earliest");
        if (!mode.equals("earliest") && !mode.equals("latest")) throw new IllegalArgumentException("--offset earliest|latest");
        String bootstrap=options.getOrDefault("bootstrap","localhost:9092");
        String group=options.getOrDefault("group","traffic-"+mode);
        String input=options.getOrDefault("input","traffic-input");
        String analyticsTopic=options.getOrDefault("analytics","traffic-analytics");
        String alertsTopic=options.getOrDefault("alerts","traffic-alerts");
        String lateTopic=options.getOrDefault("late","traffic-late");
        long watermarkSeconds=Long.parseLong(options.getOrDefault("watermark-seconds","150"));
        long windowMinutes=Long.parseLong(options.getOrDefault("window-minutes","15"));
        long gapMinutes=Long.parseLong(options.getOrDefault("gap-minutes","15"));
        double threshold=Double.parseDouble(options.getOrDefault("slow-mph","20"));
        int parallelism=Integer.parseInt(options.getOrDefault("parallelism","2"));
        boolean bounded=Boolean.parseBoolean(options.getOrDefault("bounded","false"));
        if (watermarkSeconds<0 || windowMinutes<=0 || gapMinutes<=0 || !Double.isFinite(threshold) || threshold<0 || parallelism<1) throw new IllegalArgumentException("Invalid numerical option");
        if (bounded && mode.equals("latest")) throw new IllegalArgumentException("Bounded experiment requires earliest");
        StreamExecutionEnvironment env=StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(parallelism);
        env.enableCheckpointing(2000);
        env.getConfig().setAutoWatermarkInterval(100);
        var builder=KafkaSource.<TrafficEvent>builder()
                .setBootstrapServers(bootstrap).setTopics(input).setGroupId(group)
                .setStartingOffsets(mode.equals("earliest")?OffsetsInitializer.earliest():OffsetsInitializer.latest())
                .setProperty("commit.offsets.on.checkpoint","true")
                .setValueOnlyDeserializer(new EventDeserializer());
        if (bounded) builder.setBounded(OffsetsInitializer.latest());
        WatermarkStrategy<TrafficEvent> watermarks=WatermarkStrategy.<TrafficEvent>forBoundedOutOfOrderness(Duration.ofSeconds(watermarkSeconds))
                .withTimestampAssigner((event,previous)->event.timestamp);
        DataStream<TrafficEvent> stream=env.fromSource(builder.build(),watermarks,"Kafka traffic input").setParallelism(1);
        SingleOutputStreamOperator<String> analytics=stream.keyBy(e->e.link_id)
                .window(TumblingEventTimeWindows.of(Duration.ofMinutes(windowMinutes)))
                .sideOutputLateData(LATE).aggregate(new StatsAggregate(threshold),new WindowResult());
        analytics.sinkTo(sink(bootstrap,analyticsTopic)).name("Analytics Kafka sink");
        analytics.getSideOutput(LATE).map(e->JSON.writeValueAsString(e)).sinkTo(sink(bootstrap,lateTopic)).name("Late analytics Kafka sink");
        stream.keyBy(e->e.link_id).process(new Monitor(threshold,gapMinutes*60_000L))
                .sinkTo(sink(bootstrap,alertsTopic)).name("Alerts Kafka sink");
        System.out.printf("Traffic job: offset=%s, group=%s, bounded=%s, watermark=%ds, window=%dmin, gap=%dmin%n",mode,group,bounded,watermarkSeconds,windowMinutes,gapMinutes);
        env.execute("NYC traffic monitoring - "+mode);
    }

    public static class EventDeserializer extends org.apache.flink.api.common.serialization.AbstractDeserializationSchema<TrafficEvent> {
        @Override public TrafficEvent deserialize(byte[] bytes) throws java.io.IOException {return JSON.readValue(bytes,TrafficEvent.class);}
    }

    static KafkaSink<String> sink(String bootstrap,String topic) {
        return KafkaSink.<String>builder().setBootstrapServers(bootstrap)
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .setRecordSerializer(new JsonRecordSerializer(topic)).build();
    }
    public static class JsonRecordSerializer implements KafkaRecordSerializationSchema<String> {
        private final String topic;
        public JsonRecordSerializer(String topic){this.topic=topic;}
        @Override public ProducerRecord<byte[],byte[]> serialize(String value,KafkaSinkContext context,Long timestamp){
            try {
                byte[] key=JSON.readTree(value).get("link_id").asText().getBytes(StandardCharsets.UTF_8);
                return new ProducerRecord<>(topic,key,value.getBytes(StandardCharsets.UTF_8));
            } catch(Exception e){throw new IllegalArgumentException("Invalid output JSON",e);}
        }
    }
    public static class Stats {
        public long count, slow;
        public double sumSpeed,sumTravel,min=Double.POSITIVE_INFINITY,max=Double.NEGATIVE_INFINITY;
        public String linkName,borough;
        public Stats(){}
    }
    public static class StatsAggregate implements AggregateFunction<TrafficEvent,Stats,Stats> {
        private final double threshold;
        public StatsAggregate(double threshold){this.threshold=threshold;}
        public Stats createAccumulator(){return new Stats();}
        public Stats add(TrafficEvent e,Stats a){
            a.count++; a.sumSpeed+=e.speed_mph; a.sumTravel+=e.travel_time_s;
            a.min=Math.min(a.min,e.speed_mph); a.max=Math.max(a.max,e.speed_mph);
            if(e.speed_mph<threshold)a.slow++;
            a.linkName=e.link_name; a.borough=e.borough; return a;
        }
        public Stats getResult(Stats a){return a;}
        public Stats merge(Stats a,Stats b){
            a.count+=b.count;a.slow+=b.slow;a.sumSpeed+=b.sumSpeed;a.sumTravel+=b.sumTravel;
            a.min=Math.min(a.min,b.min);a.max=Math.max(a.max,b.max);
            if(b.count>0){a.linkName=b.linkName;a.borough=b.borough;}return a;
        }
    }
    public static class WindowResult extends ProcessWindowFunction<Stats,String,String,TimeWindow> {
        public void process(String key,Context ctx,Iterable<Stats> values,Collector<String> out){
            Stats a=values.iterator().next(); ObjectNode n=JSON.createObjectNode();
            n.put("type","WINDOW").put("link_id",key).put("link_name",a.linkName).put("borough",a.borough)
                    .put("window_start",ctx.window().getStart()).put("window_end",ctx.window().getEnd())
                    .put("count",a.count).put("avg_speed_mph",round(a.sumSpeed/a.count))
                    .put("avg_travel_time_s",round(a.sumTravel/a.count)).put("min_speed_mph",a.min)
                    .put("max_speed_mph",a.max).put("slow_fraction",round((double)a.slow/a.count));
            out.collect(n.toString());
        }
    }
    static double round(double v){return Math.round(v*10000d)/10000d;}

    /** Sort each key in event time using watermark-driven timers, then monitor congestion and missing data. */
    public static class Monitor extends KeyedProcessFunction<String,TrafficEvent,String> {
        private final double threshold; private final long gap;
        private transient MapState<Long,TrafficEvent> pending;
        private transient ValueState<Long> lastSeen, deadline, firstSlow;
        private transient ValueState<Integer> consecutive;
        private transient ValueState<Boolean> congested, missing;
        private transient ValueState<TrafficEvent> lastEvent;
        public Monitor(double threshold,long gap){this.threshold=threshold;this.gap=gap;}
        @Override public void open(OpenContext ctx) throws Exception {
            pending=getRuntimeContext().getMapState(new MapStateDescriptor<>("pending",Types.LONG,Types.POJO(TrafficEvent.class)));
            lastSeen=getRuntimeContext().getState(new ValueStateDescriptor<>("last-seen",Long.class));
            deadline=getRuntimeContext().getState(new ValueStateDescriptor<>("deadline",Long.class));
            firstSlow=getRuntimeContext().getState(new ValueStateDescriptor<>("first-slow",Long.class));
            consecutive=getRuntimeContext().getState(new ValueStateDescriptor<>("slow-count",Integer.class));
            congested=getRuntimeContext().getState(new ValueStateDescriptor<>("congested",Boolean.class));
            missing=getRuntimeContext().getState(new ValueStateDescriptor<>("missing",Boolean.class));
            lastEvent=getRuntimeContext().getState(new ValueStateDescriptor<>("last-event",TrafficEvent.class));
        }
        @Override public void processElement(TrafficEvent e,Context ctx,Collector<String> out) throws Exception {
            if(e.timestamp<=ctx.timerService().currentWatermark()){
                emit(out,e,"LATE_EVENT",e.timestamp,"Ignored by event-driven monitor");return;
            }
            pending.put(e.timestamp,e);
            ctx.timerService().registerEventTimeTimer(e.timestamp);
        }
        @Override public void onTimer(long t,OnTimerContext ctx,Collector<String> out) throws Exception {
            // A reading exactly at the inactivity deadline prevents a false missing-data alert.
            TrafficEvent e=pending.get(t);
            if(e!=null){
                pending.remove(t);
                if(Boolean.TRUE.equals(missing.value())){emit(out,e,"DATA_RESUMED",t,"Measurements resumed");missing.clear();}
                Long previous=lastSeen.value();
                if(previous!=null && t-previous>=gap){resetSlow();congested.clear();}
                if(e.speed_mph<threshold){
                    Integer c=consecutive.value(); int count=c==null?1:c+1;
                    consecutive.update(count); if(count==1)firstSlow.update(t);
                    if(count>=3 && t-firstSlow.value()>=8*60_000L && !Boolean.TRUE.equals(congested.value())){
                        emit(out,e,"CONGESTION_START",t,"At least 3 consecutive low-speed observations spanning at least 8 minutes");congested.update(true);
                    }
                } else {
                    if(Boolean.TRUE.equals(congested.value()))emit(out,e,"CONGESTION_END",t,"Speed recovered to threshold");
                    resetSlow();congested.clear();
                }
                // Do not delete old timers: a timestamp can also be a pending reading's timer.
                // Stale deadlines are ignored by equality check below.
                lastSeen.update(t);lastEvent.update(e);deadline.update(t+gap);
                ctx.timerService().registerEventTimeTimer(t+gap);
            }
            Long due=deadline.value();
            if(due!=null && due==t){
                TrafficEvent last=lastEvent.value();
                if(last!=null){emit(out,last,"MISSING_DATA",t,"No newer measurement before inactivity deadline");}
                missing.update(true);deadline.clear();resetSlow();congested.clear();
            }
        }
        private void resetSlow() throws Exception {consecutive.clear();firstSlow.clear();}
        private void emit(Collector<String> out,TrafficEvent e,String type,long timestamp,String reason){
            ObjectNode n=JSON.createObjectNode(); n.put("type",type).put("link_id",e.link_id).put("link_name",e.link_name)
                    .put("borough",e.borough).put("timestamp",timestamp).put("observation_timestamp",e.timestamp)
                    .put("speed_mph",e.speed_mph).put("reason",reason);
            out.collect(n.toString());
        }
    }
}
