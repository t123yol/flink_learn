package practise

import org.apache.flink.api.common.eventtime.{SerializableTimestampAssigner, WatermarkStrategy}
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.connector.kafka.sink.{KafkaRecordSerializationSchema, KafkaSink}
import org.apache.flink.connector.kafka.source.KafkaSource
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.api.scala.function.WindowFunction
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.streaming.api.windowing.windows.TimeWindow
import org.apache.flink.util.Collector

import java.sql.Timestamp
import java.time.Duration

object LateDataPractise {
  def main(args: Array[String]): Unit = {
    val  env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)
//设置kafka数据源
    val kafka = KafkaSource
      .builder()
      .setBootstrapServers("chenzepeng5:9092")
      .setTopics("total")
      .setGroupId("console-consumer-15601")
      .setStartingOffsets(OffsetsInitializer.earliest())
      .setValueOnlyDeserializer(new SimpleStringSchema())
      .build()

    //读取kafka端的数据
    val data = env.fromSource(kafka,WatermarkStrategy.noWatermarks(),"KafkaSource")

    //设定测输出流标签
    val lateDataSolve = OutputTag[student]("late-data")

    //对读取到的数据进行格式转换
    val dataStream = data.map(
      data => {
        val arr = data.split(",")
        if(arr.length >= 2){
          student(name = arr(0).trim, subject = arr(1).trim, score = arr(2).trim.toInt, timeastamp = arr(3).trim.toLong*1000)
        }else null
      }
    ).filter(_!= null)        //过滤掉无用的数据

      //设置无序处理的水位线策略，允许数据延迟3秒
      .assignTimestampsAndWatermarks(WatermarkStrategy.forBoundedOutOfOrderness[student](Duration.ofSeconds(3))
      .withTimestampAssigner(new SerializableTimestampAssigner[student] {
        override def extractTimestamp(t: student, l: Long): Long = t.timeastamp
      }))
      .keyBy(_.name)
      .window(TumblingEventTimeWindows.of(Time.seconds(15)))    //15秒滚动窗口
      .allowedLateness(Time.seconds(30))                        //允许最多迟到30秒的数据
      .sideOutputLateData(lateDataSolve)                        //迟到的数据放在测输出流
      .apply(new WindowFunction[student,String,String,TimeWindow] {
        override def apply(key: String, window: TimeWindow, input: Iterable[student], out: Collector[String]): Unit = {
          val maxScore = input.maxBy(_.score)      //获取窗口时间内最大的成绩
          val result = new StringBuilder()
          result.append(s"当前学生名为:${maxScore.name},最高成绩为${maxScore.score},对应科目为${maxScore.subject}").append(s",成绩录入时间为").append(new Timestamp(maxScore.timeastamp)).append("\n")
          out.collect(result.toString())
        }
      })


    //对数据的处理结果进行检验
    dataStream.print("主流数据")
    dataStream.getSideOutput(lateDataSolve).print("late_data")
//定义kafka接受源
    val sink = KafkaSink
      .builder()
      .setBootstrapServers("chenzepeng5:9092")
      .setRecordSerializer(KafkaRecordSerializationSchema
      .builder()
        .setTopic("result")
        .setValueSerializationSchema(new SimpleStringSchema())
        .build())
      .build()

    dataStream.map(_.toString).sinkTo(sink)
    env.execute()

  }
}
