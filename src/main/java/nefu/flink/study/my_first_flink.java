package nefu.flink.study;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;

public class my_first_flink {
    public static void main(String[] args) throws Exception {
        //初始化环境
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        //加载数据源
        DataStreamSource <String> soureDS =env.readTextFile("G:\\shixun\\flink-study\\src\\main\\java\\nefu\\flink\\study\\data\\book.txt");

        SingleOutputStreamOperator<Tuple2<String,Integer>> flatMapDS =
                soureDS.flatMap(new FlatMapFunction<String, Tuple2<String,Integer>>() {
                    public void flatMap(String s, Collector<Tuple2<String, Integer>> out) throws Exception {
                        String [] data=s.split(" ");
                        for(String word:data) {
                            out.collect(Tuple2.of(word, 1));
                        }
                    }
                });
				

        //分组
        KeyedStream<Tuple2<String, Integer>, String> keyByStream =
                flatMapDS.keyBy(new KeySelector<Tuple2<String,Integer>, String>(){
                    public String getKey(Tuple2<String, Integer> e) throws Exception {
                        return e.f0;
                    }
                });

        //聚合
        SingleOutputStreamOperator<Tuple2<String, Integer>> sumDS = keyByStream.sum(1);

        sumDS.print("sumDS>>");
				


        //执行
        env.execute();

        System.out.println("程序结束");
    }
}