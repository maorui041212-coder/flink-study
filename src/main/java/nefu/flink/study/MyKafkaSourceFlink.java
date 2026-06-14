package nefu.flink.study;

import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;

import java.util.Properties;

public class MyKafkaSourceFlink {

    public static void main(String[] args) throws Exception {

        // 1. 创建 Flink 流处理执行环境
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // 为了测试时输出更清楚，先设置并行度为 1
        env.setParallelism(1);

        // 2. 配置 Kafka 连接参数
        Properties properties = new Properties();

        // Kafka 集群地址
        properties.setProperty(
                "bootstrap.servers",
                "hadoop101:9092,hadoop102:9092,hadoop103:9092"
        );

        // 消费者组 ID
        properties.setProperty("group.id", "flink-consumer-group");

        // 反序列化配置
        properties.setProperty(
                "key.deserializer",
                "org.apache.kafka.common.serialization.StringDeserializer"
        );

        properties.setProperty(
                "value.deserializer",
                "org.apache.kafka.common.serialization.StringDeserializer"
        );

        // 第一次消费时，从最新位置开始读
        properties.setProperty("auto.offset.reset", "latest");

        // 3. 创建 Kafka Source
        FlinkKafkaConsumer<String> kafkaConsumer =
                new FlinkKafkaConsumer<>(
                        "topic_myflink",
                        new SimpleStringSchema(),
                        properties
                );

        // 4. 添加 Kafka 数据源
        DataStreamSource<String> kafkaStream = env.addSource(kafkaConsumer);

        // 5. 打印从 Kafka 读取到的数据
        kafkaStream.print("kafkaSource>>");

        // 6. 启动任务
        env.execute("Flink Read Data From Kafka");
    }
}