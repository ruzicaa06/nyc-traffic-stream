package traffic;

/** JSON schema shared with the Python producer; fields are public for Flink POJO serialization. */
public class TrafficEvent {
    public String link_id;
    public String link_name;
    public String borough;
    public long timestamp;
    public double speed_mph;
    public double travel_time_s;
    public TrafficEvent() {}
}
