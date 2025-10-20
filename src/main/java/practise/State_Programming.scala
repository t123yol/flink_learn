package practise

//【导入对应对的包】
import org.apache.flink.api.common.eventtime.WatermarkStrategy
import org.apache.flink.api.common.functions.RichFlatMapFunction
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.api.common.state.ListStateDescriptor
import org.apache.flink.connector.kafka.source.KafkaSource
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaProducer
import org.apache.flink.util.Collector

import java.sql.Timestamp
import scala.collection.convert.ImplicitConversions.{`iterable AsScalaIterable`, `iterator asScala`}
//【定义一个Grade的样例类】
case class Grade(name:String,subject:String,achievement:Int,timestamp:Long)
object State_Programming {
  def main(args: Array[String]): Unit = {

    //【创建并行度为1的Flink的流式处理环境】
    val env = StreamExecutionEnvironment.getExecutionEnvironment
      env.setParallelism(1)

    //【读取kafka的achievement主题的数据】
    val Kafka_set = KafkaSource
      .builder()
      .setBootstrapServers("hadoop100:9092")
      .setTopics("achievement")
      .setGroupId("console-consumer-42014")
      .setStartingOffsets(OffsetsInitializer.earliest())
      .setValueOnlyDeserializer(new SimpleStringSchema())
      .build()
    val achievement_Data_stream = env.fromSource(Kafka_set,WatermarkStrategy.noWatermarks(),"KafkaSource")

    //【处理数据封装样例类】
    achievement_Data_stream
      .map(data => {
        val temp = data.split(" ")
        Grade(temp(0), temp(1), temp(2).toInt, temp(3).trim.toLong)
      })
      .keyBy(_.name)
      .flatMap(new MaxData)
//      .print()
        .addSink(new FlinkKafkaProducer[String]("hadoop100:9092","achievement_result",new SimpleStringSchema()))
    env.execute()
    //【执行程序】
    env.execute()
  }
  class MaxData extends RichFlatMapFunction [Grade,String] {
    lazy val max_data = getRuntimeContext.getListState(new ListStateDescriptor[Grade]("max_data_temp",classOf[Grade]))
    override def flatMap(in: Grade, collector: Collector[String]): Unit = {
      val Data_state = max_data.get()     //获取状态
      if (Data_state.isEmpty){
        max_data.add(in)
        collector.collect(s"数据第一次进入，学生名为: ${in.name}, 最高成绩为: ${in.achievement}, 对应科目是: ${in.subject},对应时间戳为${new Timestamp(in.timestamp)}")
      }else{
        val old_max_data = Data_state.iterator().maxBy(_.achievement)
        if (in.achievement > old_max_data.achievement){
          max_data.add(in)
          collector.collect(s"最大值有更新，学生名为: ${old_max_data.name}, 以前最高成绩为: ${old_max_data.achievement}, " +
            s"对应科目是: ${old_max_data.subject}，对应时间戳为${new Timestamp(old_max_data.timestamp)},更新后的数据为【最高成绩为: ${in.achievement}, 对应科目是: ${in.subject},对应时间戳为${new Timestamp(in.timestamp)}】")
        }else{
          collector.collect(s"最大值没有更新，学生名为: ${old_max_data.name}, 最高成绩为:${old_max_data.achievement}, 对应科目是: ${old_max_data.subject},对应时间戳为${new Timestamp(old_max_data.timestamp)}")
        }
      }
    }
  }
}
//【题目】
// 输入数据为题目1中的数据,结合Flink中的状态编程，编写Flink独立应用程序，
// 求出每个学生的所有科目中的最高成绩及其对应的科目名称和成绩录入时间，
// 输入数据通过Kafka输入，
// 处理结果使用Kafka输出显示（将最高成绩作为状态保存，更新）。
