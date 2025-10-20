package NationalContestQuestions

import NationalContestQuestions.NC02.MyredisMapper
import NationalContestQuestions.NC04.StringToTime
import org.apache.flink.api.common.eventtime.{SerializableTimestampAssigner, WatermarkStrategy}
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.connector.kafka.source.KafkaSource
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.connectors.redis.RedisSink
import org.apache.flink.streaming.connectors.redis.common.config.FlinkJedisPoolConfig

import java.text.SimpleDateFormat
import java.time.Duration
case class NC60(id:Long,order_status:Int,create_time:Long,operate_time:Long)
object NC60 {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    val kafka = KafkaSource
      .builder()
      .setBootstrapServers("chenzepeng5:9092")
      .setTopics("order")
      .setGroupId("console-consumer-74310")
      .setStartingOffsets(OffsetsInitializer.earliest())
      .setValueOnlyDeserializer(new SimpleStringSchema())
      .build()

    val data = env.fromSource(kafka,WatermarkStrategy.noWatermarks(),"KafkaSource")

    //val data = env.readTextFile("input/order_data.txt")

    val dataStream = data
      .filter(line => line.startsWith("I") && line.length > 4 && !line.contains("id"))  //过滤掉无用的数据
      .map(data => {
        val arr = data.split(",")
        for (i <- 0 to arr.length -1){
          arr(i) = arr(i).replace("\"","")
          if (arr(i) == ""){
            arr(i) = "null"
          }
        }
        NC60(arr(1).toLong,arr(5).toInt,StringToTime(arr(11)),StringToTime(arr(12)))
      }).filter(_ != null)
    //dataStream.print()
      //定义无序数据处理的水位线
    val result = dataStream.assignTimestampsAndWatermarks(WatermarkStrategy.forBoundedOutOfOrderness[NC60](Duration.ofSeconds(5))
        .withTimestampAssigner(new SerializableTimestampAssigner[NC60] {
          override def extractTimestamp(t:NC60, l: Long): Long = if (t.operate_time > t.create_time) t.operate_time else t.create_time
        }))
      .filter(data => data.order_status != 1003 && data.order_status != 1005 && data.order_status!=1006)
      .map(data => (data.id,1))
      .keyBy(data => true)
      .sum(1)
      .map(_._2)

    result.print()
    val redis = new FlinkJedisPoolConfig.Builder().setHost("chenzepeng5").build()
    result.addSink(new RedisSink[Int](redis,new MyredisMapper("totalcount")))

env.execute()
  }
}
