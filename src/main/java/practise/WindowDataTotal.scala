package practise

import org.apache.flink.api.common.eventtime.WatermarkStrategy
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.connector.kafka.sink.{KafkaRecordSerializationSchema, KafkaSink}
import org.apache.flink.connector.kafka.source.KafkaSource
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.api.scala.function.WindowFunction
import org.apache.flink.streaming.api.windowing.assigners.{SlidingEventTimeWindows, TumblingEventTimeWindows}
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.streaming.api.windowing.windows.TimeWindow
import org.apache.flink.util.Collector

import java.sql.Timestamp

object WindowDataTotal {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)
//定义kafka输出源
    val kafka = KafkaSource
      .builder()
      .setBootstrapServers("chenzepeng5:9092")
      .setTopics("total")
      .setGroupId("console-consumer-15601")
      .setStartingOffsets(OffsetsInitializer.earliest())
      .setValueOnlyDeserializer(new SimpleStringSchema())
      .build()

    val data = env.fromSource(kafka,WatermarkStrategy.noWatermarks(),"KafkaSource")
//对数据进行格式转换
    val dataStream = data.map(data => {
      val arr = data.split(",")
      if(arr.length >= 2){
        student(name = arr(0).trim, subject = arr(1).trim, score = arr(2).trim.toInt, timeastamp = arr(3).trim.toLong*1000)
      }else null
    }).filter(_!= null)               //过滤无用的数据
      .assignAscendingTimestamps(_.timeastamp)
      .keyBy(_.name)
      .window(TumblingEventTimeWindows.of(Time.seconds(15)))   //设置15秒的滚动窗口
      .apply(new WindowFunction[student,String,String,TimeWindow] {
        override def apply(key: String, window: TimeWindow, input: Iterable[student], out: Collector[String]): Unit = {
          val maxScore = input.maxBy(_.score)      //获取窗口时间内的最高成绩
          val result = new StringBuilder()
          result.append(s"当前学生名为:${maxScore.name},最高成绩为${maxScore.score},对应科目为${maxScore.subject}").append(s",成绩录入时间为").append(new Timestamp(maxScore.timeastamp)).append("\n")
          out.collect(result.toString())
        }
      }).print()

    //定义kafka接收源
//    val sink = KafkaSink
//      .builder()
//      .setBootstrapServers("chenzepeng5:9092")
//      .setRecordSerializer(KafkaRecordSerializationSchema
//        .builder()
//        .setTopic("clicks")
//        .setValueSerializationSchema(new SimpleStringSchema())
//        .build())
//      .build()
////对数据进行String以满足sink要求
//    dataStream.map(_.toString).sinkTo(sink)
    env.execute()
  }
}
