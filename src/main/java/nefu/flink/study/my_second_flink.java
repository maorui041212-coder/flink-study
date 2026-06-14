package nefu.flink.study;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;

public class my_second_flink {
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();


        DataStreamSource<String> stream = env.socketTextStream("hadoop101", 7777);

        SingleOutputStreamOperator<Tuple2<String, Integer>> flatMapStream =
                stream.flatMap(new FlatMapFunction<String, Tuple2<String,Integer>>() {
                    public void flatMap(String s, Collector<Tuple2<String, Integer>> out) throws Exception {
                        String[] data = s.trim().split("\\s+");
                        for(String word:data) {
                            out.collect(  Tuple2.of(word,1));
                        }
                    }
                });

        // flatMapStream.print("flatMapStream>>");

        //分组
        KeyedStream<Tuple2<String, Integer>, String> keyByStream = flatMapStream.keyBy(new KeySelector<Tuple2<String,Integer>, String>(){
            public String getKey(Tuple2<String, Integer> e) throws Exception {
                return e.f0;
            }
        });

        //聚合统计
        SingleOutputStreamOperator<Tuple2<String, Integer>> sumStream = keyByStream.sum(1);
        sumStream.print("sumStream>>");

        env.execute();
    }

}