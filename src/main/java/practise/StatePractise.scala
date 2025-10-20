package practise

import KeyedState.ValueState.Valuestate
import org.apache.flink.api.common.eventtime.WatermarkStrategy
import org.apache.flink.api.common.functions.{FlatMapFunction, RichFlatMapFunction}
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.api.common.state.{StateDescriptor, ValueState, ValueStateDescriptor}
import org.apache.flink.configuration.Configuration
import org.apache.flink.connector.kafka.sink.{KafkaRecordSerializationSchema, KafkaSink}
import org.apache.flink.connector.kafka.source.KafkaSource
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer
import org.apache.flink.streaming.api.scala._
import org.apache.flink.util.Collector

import java.sql.Timestamp

object StatePractise {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)
//读取文本里的数据
    val data = env.readTextFile("input/12.txt")
    val kafka = KafkaSource
      .builder()
      .setBootstrapServers("chenzepeng5:9092")
      .setTopics("total")
      .setGroupId("console-consumer-13232")
      .setStartingOffsets(OffsetsInitializer.earliest())
      .setValueOnlyDeserializer(new SimpleStringSchema())
      .build()

    //读取kafka端的数据
   // val data = env.fromSource(kafka,WatermarkStrategy.noWatermarks(),"KafkaSource")

    //对数据进行格式转换
    val dataStream = data.map(data => {
      val arr = data.split(",")
      if(arr.length >= 3){
        student(name = arr(0).trim, subject = arr(1).trim, score = arr(2).trim.toInt, timeastamp = arr(3).trim.toLong*1000)
      }else null
    }).filter(_!= null)            //过滤掉不需要的数据
      .assignAscendingTimestamps(_.timeastamp)               //设置滑动窗口
      .keyBy(_.name)
      .flatMap(new MaxScore)
dataStream.print()
    val sink = KafkaSink
      .builder()
      .setBootstrapServers("chenzepeng5:9092")
      .setRecordSerializer(KafkaRecordSerializationSchema
        .builder()
        .setTopic("clicks")
        .setValueSerializationSchema(new SimpleStringSchema())
        .build())
      .build()

  //  dataStream.map(_.toString).sinkTo(sink)


env.execute()
  }
  class MaxScore extends RichFlatMapFunction[student,String]{
    //定义一个lazy的maxScore，用于储存当前的最高成绩结果
    lazy val maxScore:ValueState[student] = getRuntimeContext.getState(new ValueStateDescriptor[student]("value-state",classOf[student]))

    override def flatMap(in: student, collector: Collector[String]): Unit = {
      //获取列表里的最高成绩，如果没有，则填补默认值，避免出现运行时发生空指针错误
      val df1 = Option(maxScore.value()).getOrElse(student("","",0,0))


      //如果成功获取到了列表里的最高成绩
      val result = new StringBuilder()
      if(df1.score > 0){
        result.append(s"当前学生名为:${df1.name},最高成绩为:${df1.score},对应科目是${df1.subject}").append(",对应的成绩录入时间是：").append(new Timestamp(df1.timeastamp)).append("\n")
      }
      collector.collect(result.toString())

      //获取录入进来的数据
      val newMax = student(in.name,in.subject,in.score,in.timeastamp)
      if(newMax.name.nonEmpty && newMax.score > df1.score){
        maxScore.update(newMax)
        result.append(s"数据更新，当前学生名为:${newMax.name},最高成绩为:${newMax.score},对应科目是${newMax.subject}").append(",对应的成绩录入时间是：").append(new Timestamp(newMax.timeastamp)).append("\n")
        collector.collect(result.toString())
      }
    }
  }
}